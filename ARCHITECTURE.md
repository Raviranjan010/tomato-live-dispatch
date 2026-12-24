# Tomato Live — System Architecture & Concurrency Design

## 1. System Architecture Diagram

```
                        +---------------------------------------+
                        |   Clients / Evaluators / Dashboard    |
                        |  (REST + HMAC Webhooks + SSE + UI /)  |
                        +-------------------+-------------------+
                                            |
                                            v
+-----------------------------------------------------------------------------------+
|                        FastAPI Application (Single Deployable)                    |
|                                                                                   |
|  +-----------------------------------------------------------------------------+  |
|  | SlidingWindowRateLimitMiddleware (Redis ZSET Lua, X-RateLimit-* headers)    |  |
|  +-----------------------------------------------------------------------------+  |
|                                                                                   |
|  HTTP Routers:                                                                    |
|   - /api/eval/actors     -> Seed actors + Redis GEOADD + 60s SETEX                |
|   - /api/orders          -> Idempotent order create, GET, /status state machine   |
|   - /api/orders/:id/track-> SSE stream (Redis Pub/Sub order:track:{id})           |
|   - /api/payments/webhook-> Raw-body HMAC-SHA256 + 300s replay + webhook_events   |
|   - /api/riders/:id/*    -> GPS ping, poll offers, atomic accept                  |
|   - /api/support/ask     -> Gemini tool-calling (DB + Redis grounded tools)       |
|                                                                                   |
|  FastAPI Lifespan Background Tasks:                                               |
|   - DispatchWorker : BLPOP dispatch:queue -> GEOSEARCH -> alive/cap -> PENDING    |
|   - OfferReaper    : Every 2s -> FOR UPDATE SKIP LOCKED expired offers -> requeue  |
+------------------------+------------------------------------+---------------------+
                         |                                    |
                         v                                    v
         +-------------------------------+    +-------------------------------+
         |         PostgreSQL 18         |    |            Redis 7            |
         |                               |    |                               |
         | - users, riders, restaurants  |    | - riders:geo (GEOSEARCH)      |
         | - orders (idempotency_key)    |    | - rider:alive:{id} (60s TTL)  |
         | - dispatch_offers             |    | - dispatch:queue (LIST)       |
         |   * partial unique ACCEPTED   |    | - dispatch:retry (ZSET)       |
         | - riders CHECK active<=cap    |    | - order:track:{id} (PUB/SUB)  |
         | - webhook_events, order_events|    | - ratelimit:* (ZSET)          |
         +-------------------------------+    +-------------------------------+
```

---

## 2. Database Schema & Invariants

Seven tables enforce transactional integrity at the database layer:

1. **`users`** (`id`, `role`, `email` UNIQUE, `password_hash`, `name`)
2. **`riders`** (`id` PK/FK `users`, `capacity`, `active_orders`, `is_online`, `last_ping_at`, `lat`, `lng`)
   - **Invariant:** `CHECK (active_orders >= 0 AND active_orders <= capacity)` prevents over-allocation even under buggy callers or concurrent races.
3. **`restaurants`** (`id` PK/FK `users`, `name`, `lat`, `lng`)
4. **`orders`** (`id`, `customer_id`, `restaurant_id`, `assigned_rider_id`, `status`, `payment_status`, `total`, `delivery_lat`, `delivery_lng`, `idempotency_key` UNIQUE, timestamps)
5. **`dispatch_offers`** (`id`, `order_id`, `rider_id`, `status`, `expires_at`, `created_at`)
   - **Invariant:** `CREATE UNIQUE INDEX uq_dispatch_offers_order_accepted ON dispatch_offers (order_id) WHERE status = 'ACCEPTED'` guarantees at most one accepted offer per order at the storage engine level.
6. **`webhook_events`** (`id` PK, `event_type`, `payload` JSONB, `processed_at`)
7. **`order_events`** (`id`, `order_id`, `from_status`, `to_status`, `actor_id`, `reason`, `created_at`)

---

## 3. Concurrency & Race-Condition Protections

### A. Atomic Offer Acceptance (`POST /api/riders/:id/offers/:offerId/accept`)
Two distinct race conditions can occur during dispatch:
1. **Order Race:** Two riders attempt to accept different offers for the same order simultaneously.
2. **Rider Capacity Race:** One rider with `capacity = 1` attempts to accept two different orders simultaneously.

Both are solved inside a **single PostgreSQL transaction** using pessimistic row locking (`SELECT ... FOR UPDATE`) in canonical lock order (`Order -> DispatchOffer -> Rider`, identical to cancellation so accept vs cancel cannot deadlock):
1. Resolve `order_id` from `dispatch_offers` without locking, then lock `orders` row first -> verify `status == 'READY'` and `assigned_rider_id IS NULL`.
2. Lock `dispatch_offers` row second -> verify `status == 'PENDING'` and `expires_at > now()` (late accept returns `409 Conflict` and never assigns the order).
3. Lock `riders` row third -> verify `active_orders < capacity`.
4. Atomically update `offer.status = 'ACCEPTED'`, expire sibling `PENDING` offers for `order_id` (`SKIP LOCKED`), set `order.assigned_rider_id = rider_id`, and increment `rider.active_orders += 1`.

**Defense-in-depth:** Even if application code were bypassed, `uq_dispatch_offers_order_accepted` rejects a second accepted offer for an order, and `ck_riders_active_orders_capacity` rejects `active_orders > capacity`.

### B. Reaper, Cooldowns & Lost-Job Recovery
The background reaper uses `SELECT ... FOR UPDATE SKIP LOCKED` when scanning expired `PENDING` offers every 2 seconds. If a rider transaction currently holds a lock on an offer row, the reaper skips that row rather than blocking or deadlocking.
- **Expired Offer Cooldown:** Riders who let an offer expire enter a configurable cooldown (`OFFER_COOLDOWN_SECONDS=30`) rather than a permanent ban; fresh riders are prioritized first, and previously expired riders become eligible again after cooldown so orders never get stuck forever.
- **Lost Queue Job Recovery:** Every reaper tick also scans `READY` unassigned orders older than 4 seconds with no active `PENDING` offer and re-enqueues them (guarded via Redis `SET NX`), recovering jobs lost if a worker crashed after `BLPOP`.

### C. Idempotent Order Placement & Payment Webhooks
- **Orders:** `POST /api/orders` checks `idempotency_key` and handles concurrent insert races via `IntegrityError` recovery on the `UNIQUE(idempotency_key)` constraint, always returning HTTP `200` with the canonical existing order.
- **Webhooks:** `POST /api/payments/webhook` verifies `X-Signature` over raw request bytes (`<t>.<raw_body>`) using `hmac.compare_digest` and rejects timestamps older than 300s (`401`). On `payment.succeeded`, `data.amount` is validated against `order.total` (`400 PAYMENT_AMOUNT_MISMATCH` on underpayment); late `payment.failed` webhooks cannot downgrade an already `PAID` order. Deduplication uses `INSERT INTO webhook_events ... ON CONFLICT (id) DO NOTHING RETURNING id`.

---

## 4. Key Engineering Trade-offs

| Decision | Choice Made | Trade-off & Rationale |
|---|---|---|
| **Worker Topology** | Async tasks in FastAPI `lifespan` | Single deployable process with zero extra broker daemons, clean shutdown cancellation, and easy horizontal extraction later (Redis `BLPOP` + PostgreSQL `FOR UPDATE SKIP LOCKED` already support multi-worker consumers). |
| **Geospatial & Heartbeat** | Redis `GEOSEARCH` + `SETEX 60` | Sub-millisecond radius queries and automatic O(1) TTL expiration without heavy PostGIS extensions or continuous DB `WHERE last_ping_at > ...` table scans. |
| **Live Tracking Transport** | SSE (`text/event-stream`) + Redis Pub/Sub | Unidirectional server-to-client push fits order tracking natively, releases the DB session (`await db.close()`) before streaming so concurrent SSE clients never exhaust the DB pool, routes pre-pickup ETA via `rider -> restaurant -> customer + prep`, and streams unbuffered chunks (`X-Accel-Buffering: no`). |
| **Location Ping Persistence** | Synchronous DB + Redis update (current) | Every `POST /api/riders/:id/location` currently writes Redis (`GEOADD` + `SET 60s`) AND PostgreSQL (`UPDATE riders`). At 10,000 riders (~2,000 pings/sec), Postgres writes become the scaling bottleneck; the horizontal scaling path is keeping live GPS strictly in Redis and flushing dirty rider positions to Postgres in periodic batches. |
| **Rate Limiting** | Redis ZSET + atomic Lua script | Exact sliding-window accuracy (no fixed-window boundary bursts) across workers in a single Redis round-trip, failing open only if Redis is unreachable. |
| **AI Support Grounding** | `google-genai` manual tool loop | Disabling automatic function calling lets async SQLAlchemy/Redis tools execute in the request's event loop with per-tool actor ownership enforcement, plus a bulk `/api/support/delays` ops endpoint and deterministic fallback when `GEMINI_API_KEY` is unconfigured. |

---

## 5. Post-Commit Resilience, SSE Streaming & Verified Telemetry

- **Post-Commit Pub/Sub Isolation:** Once PostgreSQL commits an offer acceptance or status transition, Redis Pub/Sub tracking broadcasts (`publish_order_tracking_event`) are guarded so a transient Redis socket drop logs a warning rather than turning a committed DB write into an HTTP `500` (which previously caused client-side retry/audit skew when a local Redis daemon disconnected mid-run).
- **Reverse-Proxy Unbuffered SSE:** `GET /api/orders/:id/track` uses a pure ASGI rate-limit middleware (no `BaseHTTPMiddleware` response buffering) and sets `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`, and `X-Accel-Buffering: no`.
- **Clean Load Simulation Verification (`--riders 100 --orders 220 --duration 30`):** `220/220` orders created and marked `READY`, `194` offers accepted matching `194` assigned on API audit (`0` delta), `194` picked up and delivered, `1` `409` conflict cleanly rejected, and `0` double assignments in `90.28s`.
