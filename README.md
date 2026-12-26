# Tomato Live

Asynchronous order dispatch, atomic rider assignment, and real-time SSE tracking backend built with FastAPI, PostgreSQL, Redis, and Gemini tool-calling.

- **Live Deployment:** https://tomato-live-backend-1szx.onrender.com/
- **OpenAPI Docs:** https://tomato-live-backend-1szx.onrender.com/docs
- **Repository:** https://github.com/Raviranjan010/tomato-live-dispatch

---

## Architecture & Guarantees

- **Order API & State Machine:** Enforces `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` (with role-scoped cancellation). Orders require an `Idempotency-Key` header (`201` on create, `200` on replay) and cannot be `ACCEPTED` until `payment_status == 'PAID'`.
- **Signed Payment Webhooks:** `POST /api/payments/webhook` verifies HMAC-SHA256 signatures over `"<t>.<raw_body>"` with `hmac.compare_digest`, rejects timestamps outside a 300s window (`401`), enforces `data.amount >= order.total`, blocks `payment.failed` from downgrading `PAID` orders, and deduplicates events in `webhook_events`.
- **Concurrent Dispatch Engine:** Four background workers (`DispatchManager`) consume `dispatch:queue` over a dedicated blocking Redis connection (`socket_timeout=25s > BLPOP 5s` with clean teardown on shutdown) inside FastAPI `lifespan`, query `GEOSEARCH riders:geo` sorted by distance, verify live `rider:alive:{id}` 60s Redis heartbeats, strictly enforce `active_orders + pending_offers < capacity` under `FOR UPDATE SKIP LOCKED`, and issue 30s `PENDING` offers. Interrupted jobs are leased in `dispatch:inflight` and recovered idempotently on restart without wiping pending queues or delayed retries; a 2s reaper expires missed offers (with a 30s cooldown) and recovers orphaned `READY` orders.
- **Atomic Acceptance & Lock Ordering:** `POST /api/riders/:id/offers/:offerId/accept` (along with `reject`, `cancel`, and `deliver`) acquires PostgreSQL row locks in canonical `Order -> DispatchOffer -> Rider` order (`FOR UPDATE`), backed by `uq_dispatch_offers_order_accepted` (partial unique index) and `ck_riders_active_orders_capacity` (`CHECK (active_orders >= 0 AND active_orders <= capacity)`).
- **Live SSE Tracking:** `GET /api/orders/:id/track` releases its DB session before streaming and subscribes through a single shared Redis `PSUBSCRIBE order:track:*` fan-out hub (`TrackingHub`), streaming rider coordinates, status changes, and restaurant-aware Haversine ETA (`rider -> restaurant -> customer + prep` before `PICKED_UP`; `rider -> customer` after).
- **Grounded AI Support & Ops:** `POST /api/support/ask` runs a `google-genai` tool-calling loop (`get_my_recent_orders`, `get_order_status`, `get_rider_location`, `classify_delay_reason`) with per-tool ownership checks; `GET /api/support/delays` summarizes delay reasons across active orders.

### Bonus Features Implemented
1. **2-Order Route Batching:** Riders with `1` active order (`capacity >= 2`) from the same restaurant whose drop-off is within `2.5 km` receive a `-1.5 km` effective distance priority boost so compatible orders batch onto one route without violating capacity.
2. **Surge-Aware Assignment:** `DispatchManager` tracks zone `READY` backlog vs. available rider capacity in Redis (`dispatch:surge:*`) and expands the search radius up to `1.5x` (`7.5 km`) during demand spikes.
3. **Sliding-Window Rate Limiting:** Pure ASGI Redis ZSET middleware (`X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`) that does not buffer SSE streams.
4. **Live Dispatch Console (`GET /`):** Responsive dark-mode Leaflet dashboard showing restaurant, customer, moving rider, route line, status pipeline, Rider Simulator, and AI Support chat.

---

## API Reference

| Method & Path | Purpose |
|---|---|
| `GET /health` | PostgreSQL, Redis, and background worker health telemetry (`503` on outage) |
| `GET /docs` | Interactive OpenAPI / Swagger UI |
| `GET /` | Live Leaflet tracking & simulator dashboard |
| `POST /api/auth/register`, `/login` | Actor registration (`customer`, `restaurant`, `rider`; `admin` rejected) and JWT login |
| `POST /api/eval/actors` | Evaluation actor seeder (gated by `ENABLE_EVAL_HOOKS=true`) |
| `POST /api/orders` | Idempotent order placement (`Idempotency-Key` header required) |
| `GET /api/orders/:id` | Fetch order details |
| `POST /api/orders/:id/status` | Role-checked order status transitions |
| `GET /api/orders/:id/track` | Server-Sent Events (SSE) stream via `order:track:{id}` |
| `POST /api/payments/webhook` | HMAC-SHA256 payment webhook processor |
| `POST /api/riders/:id/location` | Update Redis GEO, refresh 60s heartbeat, and publish tracking updates |
| `GET /api/riders/:id/offers` | List non-expired `PENDING` dispatch offers |
| `POST /api/riders/:id/offers/:offerId/accept` | Atomically accept an offer inside one PostgreSQL transaction |
| `GET /api/dispatch/metrics` | Active backlog, batched rider count, and surge zone state |
| `POST /api/support/ask` | Gemini tool-calling order support assistant |
| `GET /api/support/delays` | Bulk delay classification summary across active orders |

---

### Example API Requests

```bash
# 1. Place order idempotently
curl -X POST https://tomato-live-backend-1szx.onrender.com/api/orders \
  -H "Authorization: Bearer <CUSTOMER_TOKEN>" \
  -H "Idempotency-Key: order-req-001" \
  -H "Content-Type: application/json" \
  -d '{"restaurant_id": "<RESTAURANT_UUID>", "total": 450.00, "delivery_lat": 12.978, "delivery_lng": 77.599}'

# 2. Check live worker & dependency health
curl https://tomato-live-backend-1szx.onrender.com/health
```

## Local Setup

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
alembic upgrade head
uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
```

### Environment Variables

| Variable | Description |
|---|---|
| `DATABASE_URL` | PostgreSQL URL (`postgres://` and `postgresql://` auto-convert to `postgresql+asyncpg://`) |
| `REDIS_URL` | Redis / Render Key Value connection URL |
| `JWT_SECRET` | HS256 JWT signing secret (ephemeral per-process fallback if unset) |
| `ADMIN_EMAIL` / `ADMIN_PASSWORD` | Idempotent startup-seeded admin credentials |
| `ENABLE_EVAL_HOOKS` | Set `true` to enable `POST /api/eval/actors` (`false` by default) |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` for evaluation webhook signing |
| `GEMINI_API_KEY` | Google AI Studio key for `/api/support/ask` |
| `DISPATCH_RADIUS_KM` | Base `GEOSEARCH` radius (`5.0`) |
| `OFFER_TIMEOUT_SECONDS` | Offer expiration window (`30`) |
| `OFFER_COOLDOWN_SECONDS` | Cooldown before re-offering an expired order to the same rider (`30`) |
| `RIDER_OFFLINE_SECONDS` | Redis heartbeat TTL (`60`) |

---

## Test Logins & Eval Credentials

1. **Automated Eval Seeder (`POST /api/eval/actors`, `ENABLE_EVAL_HOOKS=true`):**
   ```bash
   curl -X POST https://tomato-live-backend-1szx.onrender.com/api/eval/actors \
     -H "Content-Type: application/json" \
     -d '{"riders": 3, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
   ```
   Returns ready-to-use JWT Bearer tokens for riders, restaurants, and customers. Seeded eval accounts also share the default login password `eval-pass-123` for `POST /api/auth/login`.
2. **Standard Auth:** Register `customer`, `restaurant`, or `rider` accounts at `POST /api/auth/register` and sign in at `POST /api/auth/login` (`role="admin"` self-registration returns `403`).
3. **Seeded Admin Login:** Configured via `ADMIN_EMAIL` and `ADMIN_PASSWORD` environment variables on startup (`GET /api/support/delays`).
4. **Payment Webhook Secret:** `whsec_aiopen_r2_test` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>`).

---

## Feature Status

| Requirement | Status | Implementation & Verification |
|---|---|---|
| M1 Auth, roles & error envelope | Done | JWT roles (`customer`, `restaurant`, `rider`, `admin`), startup admin seed, global `{"error": ...}` handler |
| M2 Order state machine & idempotency | Done | `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, cancellations, `Idempotency-Key` (`201`/`200`) |
| M3 Rider locations & offline TTL | Done | Redis `GEOADD`/`GEOSEARCH` + `SETEX 60` (`rider:alive:{id}`) + lock-free DB update |
| M4 Concurrent dispatch & reaper | Done | 6 async workers, deduplicated queue + adaptive-backoff retry flusher, 2s reaper, 30s timeout/cooldown, `FOR UPDATE` + DB constraints |
| M5 Live SSE tracking & ETA | Done | Shared `TrackingHub` Redis `PSUBSCRIBE`, DB closed pre-stream, restaurant-aware Haversine ETA |
| M6 Signed payment webhooks | Done | Raw-body HMAC-SHA256, 300s replay window, `data.amount >= total`, `PAID` downgrade guard, `webhook_events` |
| M7 AI support & ops delay summary | Done | `google-genai` tool loop (`get_order_status`, `get_rider_location`, `classify_delay_reason`, `get_my_recent_orders`) + `GET /api/support/delays` |
| G1 Concurrency integration tests | Done | `19/19` passing in `tests/test_dispatch_concurrency.py` |
| G2 Load simulator (`100` riders, `300` orders) | Done | `scripts/simulate.py` verified (`0` double assignments, `0` over capacity, `0` HTTP `500`s) |
| Bonus: 2-order route batching | Done | Same-restaurant + `<= 2.5 km` drop affinity boost without exceeding `capacity` |
| Bonus: Surge-aware assignment | Done | Redis zone backlog vs. slots expands search radius up to `1.5x` (`GET /api/dispatch/metrics`) |
| Bonus: Sliding-window rate limiting | Done | Pure ASGI Redis ZSET Lua middleware with `X-RateLimit-*` headers |
| Bonus: Interactive Leaflet console | Done | Mobile-friendly dark dashboard at `GET /` with live Leaflet markers and SSE telemetry |

---

## Verification

### Integration, Concurrency & Security Tests (`pytest -v`)
**19 passed in 21.56s** against PostgreSQL 18.1 and Redis:
- Parallel and sequential `Idempotency-Key` creation plus cross-customer conflict (`409`) and coordinate/amount validation (`422`)
- JWT tampering, missing-`exp`, and expiration (`401`), cross-account authorization (`403`), and admin self-registration blocking (`403`)
- Forged signature, stale/future timestamp (`> 300s`), concurrent webhook replays, invalid/underpaid amounts, and late `payment.failed` rejection
- Dual-rider parallel offer acceptance race (`200` / `409`), `capacity=1` strict pending + accept race, and 15 parallel accept-vs-cancel races (`0` deadlocks)
- Expired offer `409` rejection, reaper re-dispatch, offline rider skipping, and cooldown re-eligibility
- Non-destructive startup recovery preserving `dispatch:queue` / `dispatch:retry`, recovering crashed `dispatch:inflight` leases, and surviving Redis enqueue outages during `READY` transitions
- 60 concurrent live TCP SSE streams on a 15-connection DB pool without pool exhaustion
- Restaurant-aware pre-pickup vs. post-pickup ETA, 2-order route batching, surge zone metrics, startup admin seeding + `/api/support/delays`, and AI prompt-injection/ownership enforcement

### 100-Rider / 300-Order Local Load Simulation (`scripts/simulate.py --riders 100 --orders 300 --duration 120 --ping-interval 5.0 --ignore-pct 0.10 --late-pct 0.10 --sse-streams 60`)
- **Timing Windows:** `total=112.45s` (`workload=83.48s` at `3.59 orders/s`, `drain=27.38s`, `audit=1.59s`), `1797` GPS pings at `5.0s` cadence
- **Accuracy & Invariants:** `300/300` created, `300/300` marked `READY`, `300/300` assigned and delivered on API audit, `201` ignored offers rotated, `3/3` late accepts rejected `409` (`0` unexpected `200`), `0` double assignments, `0` riders over capacity, `0` HTTP `500`s, `60/60` SSE streams (`373` frames: `294` status + `19` location events)
- **Latency:** `READY->assigned p50=1.22s / p95=2.94s / max=33.81s`; API latency `p50=159.77ms / p95=804.96ms / max=18071.23ms`

### 100-Rider / 300-Order Live Render Simulation (`https://tomato-live-backend-1szx.onrender.com`)
- **Timing Windows:** `total=490.49s` (`workload=344.06s` at `0.87 orders/s`, `drain=65.03s`, `audit=81.39s`), `3185` GPS pings at `5.0s` cadence
- **Accuracy & Invariants:** `300/300` created, `300/300` marked `READY`, `300/300` assigned and delivered on API audit, `233` ignored offers rotated, `22/22` late accepts rejected `409` (`0` unexpected `200`), `0` double assignments, `0` riders over capacity, `0` HTTP `500`s, `60/60` SSE streams (`386` frames: `266` status + `60` location events)
- **Latency:** `READY->assigned p50=26.78s / p95=229.5s / max=325.62s`; API latency `p50=4038.11ms / p95=12280.41ms / max=30166.45ms`

---

## AI Usage Log

| Area | AI Assistance | Manual Verification & Adjustments |
|---|---|---|
| Schema & Migrations | Drafted SQLAlchemy 2.0 async models and initial Alembic migration | Ran `alembic upgrade head` on PostgreSQL 18.1 and inspected `\d` for partial unique index and `CHECK` constraint |
| Concurrency & Dispatch | Designed `FOR UPDATE` locking, Redis ZSET rate-limit Lua script, and `TrackingHub` fan-out | Caught and fixed AB-BA accept/cancel deadlock (`Order -> DispatchOffer -> Rider`), SSE DB pool leak (`await db.close()`), and worker pending-capacity piling via `pytest` and 300-order simulations |
| AI Support & Leaflet UI | Scaffolded `google-genai` tool declarations and vanilla Leaflet tracking console | Added per-tool ownership checks, `get_my_recent_orders`, and verified live SSE frames and tool execution end-to-end |
