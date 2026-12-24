# Tomato Live — Order Dispatch & Live Tracking Backend

Tomato Live is a single-deployable FastAPI backend for real-time food delivery dispatch, atomic PostgreSQL rider offer acceptance, and Redis Pub/Sub SSE tracking.
It enforces role-checked order state machines, raw-body HMAC-SHA256 payment webhooks, Redis GEO + 60s heartbeat liveness, and Gemini tool-calling AI support.
Designed for high concurrency with row-level `FOR UPDATE` locking, partial unique indexes, and sliding-window Redis rate limiting.

---

## Tech Stack

- **API & Runtime:** Python 3.11+, FastAPI, Pydantic v2, Uvicorn
- **Database:** PostgreSQL 18, SQLAlchemy 2.0 async (`asyncpg`), Alembic migrations
- **Real-time & Queue:** Redis (`redis-py` async) for `GEOADD`/`GEOSEARCH`, 60s `SETEX` heartbeat liveness, `dispatch:queue` list + delayed retry ZSET, Pub/Sub (`order:track:{id}`), and sliding-window rate limiting
- **AI Support:** Google Gemini (`google-genai`) tool-calling with `get_order_status`, `get_rider_location`, and `classify_delay_reason`
- **Background Workers:** Async dispatch worker + 2s offer timeout reaper running inside FastAPI `lifespan`

---

## Setup & Installation

### 1. Prerequisites
- Python 3.11+
- PostgreSQL 15+ running on `127.0.0.1:5432`
- Redis 7+ running on `127.0.0.1:6379`

### 2. Install Dependencies
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Configure Environment
```bash
cp .env.example .env
```

Required environment variables (`.env.example`):

| Variable | Default / Example | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@127.0.0.1:5432/tomato_live` | Async PostgreSQL connection string |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis URL for GEO, queue, heartbeat, Pub/Sub, rate limiting |
| `JWT_SECRET` | `change_me_to_a_strong_random_jwt_secret` | HS256 JWT signing secret |
| `ENABLE_EVAL_HOOKS` | `true` (defaults `false` in app config) | Enables `POST /api/eval/actors` |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 webhook signature secret |
| `GEMINI_API_KEY` | `your_gemini_api_key_here` | Gemini API key for `/api/support/ask` |
| `DISPATCH_RADIUS_KM` | `5.0` | Redis `GEOSEARCH` radius around restaurant |
| `OFFER_TIMEOUT_SECONDS` | `30` | Dispatch offer expiration window |
| `OFFER_COOLDOWN_SECONDS` | `30` | Cooldown before re-offering an expired order to the same rider |
| `RIDER_OFFLINE_SECONDS` | `60` | Redis `rider:alive:{id}` heartbeat TTL |

### 4. Run Database Migrations
```bash
alembic upgrade head
```

### 5. Start the Server
```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```
- **Live Dark-Theme Dashboard:** http://127.0.0.1:8000/
- **OpenAPI / Swagger Docs:** http://127.0.0.1:8000/docs

---

## Feature Checklist

- [x] Consistent JSON error envelope `{"error": {"code", "message", "details"}}` across HTTP, validation, and domain errors
- [x] `POST /api/eval/actors` actor seeder (gated by `ENABLE_EVAL_HOOKS=true`), seeds DB + Redis GEO + 60s alive keys
- [x] `POST /api/orders` with concurrency-safe `Idempotency-Key` header (returns HTTP `200` on replay, `201` on create)
- [x] `POST /api/payments/webhook` with raw-body `X-Signature` HMAC-SHA256 verification (`hmac.compare_digest`), 300s timestamp window, and `webhook_events` idempotency
- [x] `POST /api/orders/:id/status` role-checked state machine (`PLACED -> ACCEPTED (PAID only) -> READY -> PICKED_UP -> DELIVERED`, plus role-scoped `CANCELLED`)
- [x] `POST /api/riders/:id/location` updating PostgreSQL + Redis `GEOADD riders:geo` + `SETEX rider:alive:{id} 60 "1"` + Pub/Sub updates
- [x] `GET /api/riders/:id/offers` returning non-expired `PENDING` offers
- [x] `POST /api/riders/:id/offers/:offerId/accept` with `FOR UPDATE` locks on `dispatch_offers -> orders -> riders`, partial unique index, and `CHECK (active_orders >= 0 AND active_orders <= capacity)`
- [x] `GET /api/orders/:id` order inspection endpoint
- [x] `GET /api/orders/:id/track` SSE stream via Redis Pub/Sub `order:track:{id}` with Haversine ETA in minutes
- [x] `POST /api/support/ask` Gemini tool-calling grounded in `get_order_status`, `get_rider_location`, and `classify_delay_reason`
- [x] Lifespan background async dispatch worker + 2s offer timeout reaper
- [x] Redis sliding-window rate limiting middleware emitting `X-RateLimit-*` headers
- [x] Dark-themed responsive dashboard at `GET /` (Live Order Tracker, Rider Simulator, AI Support Chat)

---

## Test Credentials & Quick Eval Workflow

1. **Instant Eval Actor Seeding (`ENABLE_EVAL_HOOKS=true`):**
   Generate JWT tokens for customers, restaurants, and online Redis GEO riders in one call (seeded users share default eval password `eval-pass-123` for optional `/api/auth/login`):
   ```bash
   curl -X POST http://127.0.0.1:8000/api/eval/actors \
     -H "Content-Type: application/json" \
     -d '{"riders": 3, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
   ```
2. **Standard Auth:** Register (`customer`, `restaurant`, `rider`; public `admin` self-registration is blocked with `403`) or sign in via `POST /api/auth/register` and `POST /api/auth/login`.
3. **Payment Webhook Secret:** `whsec_aiopen_r2_test` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>`).
4. **Ops Delay Summary:** `GET /api/support/delays` returns bulk delay classifications across active non-terminal orders.

---

## Testing & Load Simulation

### Run Concurrency & Integration Tests
```bash
pytest -v
```
Covers (13 tests):
- Parallel offer acceptance races (dual riders on one order + capacity=1 rider on two orders) and accept-vs-cancel deadlock safety
- Expired offer 409 rejection, background reaper re-dispatch, and cooldown re-eligibility
- Concurrent & sequential idempotent order creation
- Forged signature, stale timestamp (`> 300s`), underpayment (`amount < total`), late `payment.failed` protection, and replayed webhook rejection
- 60 concurrent live SSE streams without DB pool exhaustion, restaurant-aware pre-pickup ETA, rate-limit 429, admin signup rejection, and AI tool ownership enforcement

### Run 100-Rider / 240-Order Simulation (2 Minutes)
With the server running on `http://127.0.0.1:8000`:
```bash
python scripts/simulate.py --riders 100 --orders 240 --duration 120
```
Asserts **zero double assignments** across all dispatched orders.

Verified clean run (`--riders 100 --orders 220 --duration 30`, uninterrupted PostgreSQL + Redis):
- `Orders created`: `220/220` (`220` marked `READY`)
- `Offers accepted`: `194` (matches `Assigned (API audit): 194`, `0` reconciliation delta)
- `409 race conflicts`: `1`
- `Orders picked up / delivered`: `194 / 194`
- `Double assignments`: `0` (`90.28s` elapsed)

---

## AI Usage Log

| Phase | Usage | Verification Performed |
|---|---|---|
| Schema & Migrations | Generated SQLAlchemy 2.0 async models and Alembic migration `0001_initial_schema.py` including `CHECK` constraints and partial unique index | Executed `alembic upgrade head` against PostgreSQL 18.1 |
| Concurrency & State Machine | Designed `FOR UPDATE` lock ordering (`dispatch_offer -> order -> rider`), Redis sliding-window Lua script, and lifespan dispatch worker/reaper | Verified via `pytest` parallel `asyncio.gather` race tests and `scripts/simulate.py` |
| AI Support & UI | Built `google-genai` multi-turn tool loop and `#0f1115` vanilla HTML/CSS/JS dashboard | Tested grounded responses and SSE live stream updates end-to-end |
