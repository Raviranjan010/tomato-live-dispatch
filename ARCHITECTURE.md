# Tomato Live — Architecture & Concurrency Walkthrough

## 1. System Overview

```
                    +-------------------------------------------+
                    | Clients / Evaluators / Leaflet Console    |
                    |  REST + HMAC Webhooks + SSE (GET /)       |
                    +---------------------+---------------------+
                                          |
                                          v
+-------------------------------------------------------------------------------+
|                    Single-Deployable FastAPI Process (1 Worker)               |
|                                                                               |
|  SlidingWindowRateLimitMiddleware (Pure ASGI Redis ZSET Lua, unbuffered SSE)  |
|                                                                               |
|  HTTP Routers:                                                                |
|   /api/eval/actors       Seed DB actors + Redis GEOADD + 60s heartbeat        |
|   /api/orders            Idempotent create, GET, role-checked /status         |
|   /api/orders/:id/track  SSE via shared TrackingHub (releases DB pre-stream)  |
|   /api/payments/webhook  Raw-body HMAC-SHA256, amount check, webhook_events   |
|   /api/riders/:id/*      GPS ping, offer poll, atomic /accept                 |
|   /api/dispatch/metrics  Active backlog, batched riders, surge zone state     |
|   /api/support/ask|delays Gemini tool-calling (per-tool ownership checks)     |
|                                                                               |
|  FastAPI Lifespan Tasks:                                                      |
|   DispatchManager: 4 workers (BLPOP dispatch:queue) + 0.5s retry flusher      |
|                    + 2s reaper (SKIP LOCKED expiry & lost-job recovery)       |
|   TrackingHub:     1 shared Redis PSUBSCRIBE order:track:* -> asyncio.Queues  |
+---------------------+-----------------------------------+---------------------+
                      |                                   |
                      v                                   v
      +-------------------------------+   +-------------------------------+
      |          PostgreSQL           |   |             Redis             |
      | - users, riders, restaurants  |   | - riders:geo (GEOADD/SEARCH)  |
      | - orders (idempotency_key)    |   | - rider:alive:{id} (60s TTL)  |
      | - dispatch_offers             |   | - dispatch:queue / :retry     |
      |   * partial unique ACCEPTED   |   | - dispatch:surge:{zone}       |
      | - riders CHECK active<=cap    |   | - order:track:* (Pub/Sub)     |
      | - webhook_events, order_events|   | - ratelimit:* (ZSET)          |
      +-------------------------------+   +-------------------------------+
```

---

## 2. Data Model

Seven PostgreSQL tables enforce relational and concurrency invariants at the storage layer ([`app/models.py`](app/models.py), [`alembic/versions/0001_initial_schema.py`](alembic/versions/0001_initial_schema.py)):

| Table | Key Columns | Constraints & Indexes |
|---|---|---|
| `users` | `id` (UUID PK), `role` (`customer`, `restaurant`, `rider`, `admin`), `email`, `password_hash`, `name` | `UNIQUE(email)` |
| `riders` | `id` (UUID PK/FK `users`), `capacity`, `active_orders`, `is_online`, `last_ping_at`, `lat`, `lng` | `CHECK (active_orders >= 0 AND active_orders <= capacity)` |
| `restaurants` | `id` (UUID PK/FK `users`), `name`, `lat`, `lng` | FK `users.id` |
| `orders` | `id`, `customer_id`, `restaurant_id`, `assigned_rider_id`, `status`, `payment_status`, `total` (`NUMERIC(10,2)`), `delivery_lat/lng`, `idempotency_key`, timestamps | `UNIQUE(idempotency_key)` |
| `dispatch_offers` | `id`, `order_id`, `rider_id`, `status` (`PENDING`, `ACCEPTED`, `REJECTED`, `EXPIRED`), `expires_at`, `created_at` | Partial unique index `uq_dispatch_offers_order_accepted` on `(order_id) WHERE status = 'ACCEPTED'` |
| `webhook_events` | `id` (VARCHAR PK), `event_type`, `payload` (JSONB), `processed_at` | Primary key deduplicates replayed webhooks |
| `order_events` | `id`, `order_id`, `from_status`, `to_status`, `actor_id`, `reason`, `created_at` | Immutable state transition audit log |

---

## 3. Architectural Trade-offs

| Decision | Choice Made | Trade-off & Rationale |
|---|---|---|
| **Worker Topology** | Async worker pool in FastAPI `lifespan` | Single deployable with no external broker daemons; `BLPOP` + `FOR UPDATE SKIP LOCKED` already allows splitting out dedicated worker processes later. |
| **Geospatial & Liveness** | Redis `GEOSEARCH` + 60s `SETEX` TTL | Sub-millisecond radius queries and automatic offline expiry without PostGIS overhead or full-table `last_ping_at` scans. |
| **Realtime Transport** | SSE (`text/event-stream`) + 1 shared `TrackingHub` | Fits unidirectional tracking natively over standard HTTP proxies without WebSocket upgrade complexity, and caps Redis Pub/Sub at 1 connection per process. |
| **Rate Limiting** | Pure ASGI Redis ZSET Lua middleware | Exact sliding-window enforcement across requests without buffering SSE streaming responses. |
| **AI Support** | Manual `google-genai` tool loop | Executes async SQLAlchemy/Redis tools in the request loop with per-tool ownership checks and deterministic fallback when `GEMINI_API_KEY` is absent. |

---

## 4. Walkthrough Questions

### How Double Assignment Is Prevented
1. **Strict Dispatch Invariant:** Before creating a `PENDING` offer, the worker locks the `orders` row (`FOR UPDATE SKIP LOCKED`), selects eligible alive riders, locks the candidate `riders` row (`FOR UPDATE SKIP LOCKED`), and verifies `rider.active_orders + live_pending_offers < rider.capacity`. If no rider has room, the order is re-queued to `dispatch:retry` rather than over-allocating.
2. **Canonical Transaction Lock Order on Accept:** `POST /api/riders/:id/offers/:offerId/accept` resolves `order_id` without locking, then acquires row locks in the exact same hierarchy as cancellation and delivery (`orders -> dispatch_offers -> riders` via `FOR UPDATE`). This prevents AB-BA deadlocks when riders and restaurants race to accept and cancel concurrently.
3. **Database-Level Guarantees:** `dispatch_offers` enforces a partial unique index `uq_dispatch_offers_order_accepted` on `(order_id) WHERE status = 'ACCEPTED'`, and `riders` enforces `CHECK (active_orders >= 0 AND active_orders <= capacity)`. Even if application logic were bypassed, PostgreSQL rejects double assignment and over-capacity writes.

### What Happens When a Rider Accepts After Timeout
1. If the 2s background reaper already transitioned the offer to `EXPIRED` and re-enqueued the order, `/accept` sees `offer.status != 'PENDING'` and returns `409 Conflict` (`OFFER_NOT_PENDING`).
2. If the rider wins the race against the reaper before the 2s sweep runs, `/accept` checks `offer.expires_at <= now()` inside the transaction, updates `offer.status = 'EXPIRED'`, commits, and returns `409 Conflict` (`OFFER_EXPIRED`). In neither case is the order assigned to the late rider.
3. Riders whose offer expires enter a `30s` cooldown (`OFFER_COOLDOWN_SECONDS`) rather than a permanent ban: fresh nearby riders are tried first, and previously expired riders become eligible again once the cooldown passes so orders cannot get stranded.

### How Location Writes Scale
- **Current Design:** `POST /api/riders/:id/location` writes GPS coordinates and `60s` liveness to Redis (`GEOADD riders:geo` and `SET ... EX 60`), updates `riders (lat, lng, last_ping_at, is_online)` in PostgreSQL, and publishes live ETA updates (`rider -> restaurant -> customer + prep` before pickup; `rider -> customer` after pickup) to `order:track:{id}`.
- **Bottleneck & Scaling Path:** At 10,000 active riders pinging every 5 seconds (~2,000 writes/sec), synchronous PostgreSQL `UPDATE riders` statements per ping become the primary I/O bottleneck. Because dispatch queries already read live positions from Redis `GEOSEARCH` and liveness from `rider:alive:{id}`, scaling to 10k+ riders only requires keeping pings in Redis (`GEOADD` + `SETEX` + a dirty rider set `riders:dirty`) and letting a background batch flusher persist rider coordinates to PostgreSQL every 5–10 seconds via `UNNEST` bulk updates.

---

## 5. SSE & Proxy Connection Efficiency

- **Zero DB Connections Held by SSE:** `track_order_sse` loads the initial order, rider, and restaurant snapshot, explicitly closes the SQLAlchemy session (`await db.close()`), and only then enters the streaming generator.
- **Single Shared Redis Subscriber:** `TrackingHub` holds one `PSUBSCRIBE order:track:*` connection per worker process and fans messages out to per-client `asyncio.Queue`s. Opening 60+ simultaneous SSE streams consumes zero extra PostgreSQL or Redis connections.
- **Unbuffered Reverse-Proxy Streaming:** Rate limiting runs as pure ASGI middleware (no `BaseHTTPMiddleware` response buffering), and `/api/orders/:id/track` emits `Cache-Control: no-cache` and `X-Accel-Buffering: no`.
