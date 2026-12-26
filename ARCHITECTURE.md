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
|   DispatchManager: 6 workers (dedicated BLPOP socket) + adaptive retry flusher |
|                    + 2s reaper (SKIP LOCKED expiry, inflight & 48h escalation) |
|   TrackingHub:     1 dedicated Redis PSUBSCRIBE order:track:* -> asyncio.Queues|
+---------------------+-----------------------------------+---------------------+
                      |                                   |
                      v                                   v
      +-------------------------------+   +-------------------------------+
      |          PostgreSQL           |   |             Redis             |
      | - users, riders, restaurants  |   | - riders:geo (GEOADD/SEARCH)  |
      | - orders (idempotency_key)    |   | - rider:alive:{id} (60s TTL)  |
      | - dispatch_offers             |   | - dispatch:queue / :queued    |
      |   * partial unique ACCEPTED   |   |   :retry / :inflight          |
      | - riders CHECK active<=cap    |   | - dispatch:surge:{zone}       |
      | - webhook_events, order_events|   | - order:track:* / ratelimit:* |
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

## 4. Queue Recovery, Failure Handling & Known Limitations

- **Separated Redis Connection Pools (<= 50 Connection Budget):** `app/redis_client.py` isolates fast non-blocking commands (`max_connections=35`, `socket_timeout=5s`), `BLPOP` blocking pops (`max_connections=5`, `socket_timeout=25s > BLPOP 5s`, torn down explicitly on shutdown via `close_blocking_redis()` + `disconnect(inuse_connections=True)`), and `TrackingHub` `PSUBSCRIBE` (`max_connections=5`, `socket_timeout=None`), capping total connections at `45 <= 50` for Render Valkey 8.1.3.
- **Complete Redis Flush / Reboot Recovery (Valkey No-Persistence Resilience):** Render Valkey 8.1.3 (`25 MB`, `allkeys-lru`, `no persistence`) serves only as volatile working memory. Upon startup or empty `riders:geo`, `_rehydrate_online_riders_in_redis()` rebuilds active rider coordinates and remaining 60s TTLs directly from PostgreSQL, while `reap_expired_offers()` re-enqueues unassigned `READY` orders—all DB invariants (`active_orders`, `assigned_rider_id`) stay authoritative in Neon PostgreSQL.
- **Non-Destructive Startup & Crash Recovery:** `_recover_pending_work_on_start()` preserves `dispatch:queue` and delayed `dispatch:retry` entries across restarts, recovers interrupted leases from `dispatch:inflight`, and syncs `DISPATCH_QUEUED_SET`. Active `READY` transitions tolerate transient Redis outages cleanly because PostgreSQL commits first and `reap_expired_offers()` re-enqueues unassigned `READY` orders once Redis reconnects.
- **Retry Escalation (Zero Silent Abandonment):** Orders unable to find an eligible rider escalate after 30 minutes by recording an idempotent `DISPATCH_ESCALATED_NO_RIDER` audit event in `order_events`, incrementing `escalated_unassigned` on `GET /api/dispatch/metrics`, and continuing low-frequency 300s recovery sweeps (plus 5-minute reaper fallback scans up to 48 hours) so production orders never drop silently.
- **Known Limitations & Hosting Stack Notes:**
  - **Live Infrastructure:** Render Free Web (`0.15 CPU`, `512 MB RAM`, Singapore; sleeps after 15 minutes idle), Neon Free PostgreSQL (Singapore; no fixed 30-day expiry), and Render Valkey 8.1.3 (Singapore internal network; `25 MB` / `50` connections / `allkeys-lru` / `no persistence`). Under unthrottled `2.51 orders/s` + `~200 RPS` rider polling, Render's `0.15 CPU` saturates HTTP requests (`p95=15.6s`) compared to multi-core local runs (`p50=1.22s`).
  - **Location Write Scaling:** `POST /api/riders/:id/location` writes PostgreSQL synchronously per ping alongside Redis; batching DB persistence every 5–10s via a Redis dirty set is the planned next optimization for 10k+ riders.

---

## 5. Walkthrough Questions

### How Double Assignment Is Prevented
1. **Strict Dispatch Invariant:** Before creating a `PENDING` offer, the worker locks the `orders` row (`FOR UPDATE SKIP LOCKED`), selects eligible alive riders, locks the candidate `riders` row (`FOR UPDATE SKIP LOCKED`), and verifies `rider.active_orders + live_pending_offers < rider.capacity`. If no rider has room, the order is scheduled into `dispatch:retry` rather than over-allocating.
2. **Canonical Transaction Lock Order Everywhere:** `POST /api/riders/:id/offers/:offerId/accept`, `POST /api/riders/:id/offers/:offerId/reject`, cancellation, and delivery all resolve IDs first and lock PostgreSQL rows in the exact canonical hierarchy `Order -> DispatchOffer -> Rider` (`FOR UPDATE`). This guarantees zero AB-BA deadlocks when riders and restaurants act concurrently.
3. **Database-Level Guarantees:** `dispatch_offers` enforces a partial unique index `uq_dispatch_offers_order_accepted` on `(order_id) WHERE status = 'ACCEPTED'`, and `riders` enforces `CHECK (active_orders >= 0 AND active_orders <= capacity)`. Even if application logic were bypassed, PostgreSQL rejects double assignment and over-capacity writes.

### What Happens When a Rider Accepts After Timeout
1. If the 2s background reaper already transitioned the offer to `EXPIRED` and re-enqueued the order, `/accept` sees `offer.status != 'PENDING'` and returns `409 Conflict` (`OFFER_NOT_PENDING`).
2. If the rider wins the race against the reaper before the 2s sweep runs, `/accept` checks `offer.expires_at <= now()` inside the transaction, updates `offer.status = 'EXPIRED'`, commits, and returns `409 Conflict` (`OFFER_EXPIRED`). In neither case is the order assigned to the late rider.
3. Riders whose offer expires enter a `30s` cooldown (`OFFER_COOLDOWN_SECONDS`) rather than a permanent ban: fresh nearby riders are tried first, and previously expired riders become eligible again once the cooldown passes so orders cannot get stranded.

### How Location Writes Scale
- **Current Design:** `POST /api/riders/:id/location` writes GPS coordinates and `60s` liveness to Redis (`GEOADD riders:geo` and `SET ... EX 60`), updates `riders (lat, lng, last_ping_at, is_online)` in PostgreSQL, and publishes live ETA updates (`rider -> restaurant -> customer + prep` before pickup; `rider -> customer` after pickup) to `order:track:{id}`.
- **Bottleneck & Scaling Path:** At 10,000 active riders pinging every 5 seconds (~2,000 writes/sec), synchronous PostgreSQL `UPDATE riders` statements per ping become the primary I/O bottleneck. Because dispatch queries already read live positions from Redis `GEOSEARCH` and liveness from `rider:alive:{id}`, scaling to 10k+ riders only requires keeping pings in Redis (`GEOADD` + `SETEX` + a dirty rider set `riders:dirty`) and letting a background batch flusher persist rider coordinates to PostgreSQL every 5–10 seconds via `UNNEST` bulk updates.

---

## 6. SSE & Proxy Connection Efficiency

- **Zero DB Connections Held by SSE:** `track_order_sse` loads the initial order, rider, and restaurant snapshot, explicitly closes the SQLAlchemy session (`await db.close()`), and only then enters the streaming generator.
- **Single Shared Redis Subscriber:** `TrackingHub` holds one `PSUBSCRIBE order:track:*` connection per worker process and fans messages out to per-client `asyncio.Queue`s. Opening 60+ simultaneous SSE streams consumes zero extra PostgreSQL or Redis connections.
- **Unbuffered Reverse-Proxy Streaming:** Rate limiting runs as pure ASGI middleware (no `BaseHTTPMiddleware` response buffering), and `/api/orders/:id/track` emits `Cache-Control: no-cache` and `X-Accel-Buffering: no`.
