import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import time
import uuid

import httpx
from httpx import AsyncClient
import pytest
from sqlalchemy import select

from app.config import get_settings
from app.database import get_session_factory
from app.models import DispatchOffer, OfferStatus, Order, OrderStatus, PaymentStatus, Rider
from app.redis_client import get_redis


def sign_webhook_payload(raw_body: bytes, timestamp: int | None = None, secret: str | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    sec = secret or get_settings().PAYMENT_WEBHOOK_SECRET
    signed = f"{ts}.".encode("utf-8") + raw_body
    sig = hmac.new(sec.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


async def seed_actors(client: AsyncClient, riders: int = 2, capacity: int = 2) -> dict:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": capacity,
        },
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def create_paid_ready_order(client: AsyncClient, actors: dict, idem_key: str) -> dict:
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]

    create_resp = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {customer['token']}",
            "Idempotency-Key": idem_key,
        },
        json={
            "restaurant_id": restaurant["id"],
            "total": 325.50,
            "delivery_lat": 12.9800,
            "delivery_lng": 77.6000,
        },
    )
    assert create_resp.status_code == 201, create_resp.text
    order = create_resp.json()

    # Cannot accept before payment
    unpaid_accept = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert unpaid_accept.status_code == 409
    assert unpaid_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Pay via signed webhook
    raw_body = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": 325.50},
        }
    ).encode("utf-8")
    wh_resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": sign_webhook_payload(raw_body), "Content-Type": "application/json"},
    )
    assert wh_resp.status_code == 200, wh_resp.text

    # Accept then mark READY
    acc_resp = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert acc_resp.status_code == 200, acc_resp.text

    ready_resp = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "READY"},
    )
    assert ready_resp.status_code == 200, ready_resp.text
    return order


@pytest.mark.asyncio
async def test_idempotent_order_creation_sequential_and_parallel(client: AsyncClient) -> None:
    actors = await seed_actors(client, riders=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    idem_key = f"idem-{uuid.uuid4().hex}"

    payload = {
        "restaurant_id": restaurant["id"],
        "total": 450.00,
        "delivery_lat": 12.975,
        "delivery_lng": 77.599,
    }
    headers = {
        "Authorization": f"Bearer {customer['token']}",
        "Idempotency-Key": idem_key,
    }

    r1, r2, r3 = await asyncio.gather(
        client.post("/api/orders", headers=headers, json=payload),
        client.post("/api/orders", headers=headers, json=payload),
        client.post("/api/orders", headers=headers, json=payload),
    )
    statuses = sorted([r1.status_code, r2.status_code, r3.status_code])
    assert statuses == [200, 200, 201], f"Unexpected statuses: {statuses}"

    order_ids = {r.json()["id"] for r in (r1, r2, r3)}
    assert len(order_ids) == 1

    # Sequential replay must always return 200 with identical order
    r4 = await client.post("/api/orders", headers=headers, json=payload)
    assert r4.status_code == 200
    assert r4.json()["id"] == next(iter(order_ids))

    # Missing Idempotency-Key returns standard error envelope
    missing = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {customer['token']}"},
        json=payload,
    )
    assert missing.status_code == 400
    assert missing.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"


@pytest.mark.asyncio
async def test_forged_expired_and_replayed_webhooks(client: AsyncClient) -> None:
    actors = await seed_actors(client, riders=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]

    order_resp = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {customer['token']}",
            "Idempotency-Key": f"wh-{uuid.uuid4().hex}",
        },
        json={
            "restaurant_id": restaurant["id"],
            "total": 200.0,
            "delivery_lat": 12.972,
            "delivery_lng": 77.595,
        },
    )
    assert order_resp.status_code == 201
    order_id = order_resp.json()["id"]

    event_id = f"evt_{uuid.uuid4().hex}"
    raw_body = json.dumps(
        {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 200.0},
        }
    ).encode("utf-8")

    # 1. Forged signature -> 401
    forged_sig = sign_webhook_payload(raw_body, secret="wrong_secret")
    resp_forged = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": forged_sig, "Content-Type": "application/json"},
    )
    assert resp_forged.status_code == 401
    assert resp_forged.json()["error"]["code"] == "INVALID_SIGNATURE"

    # 2. Expired timestamp (> 300s old) -> 401
    old_ts = int(time.time()) - 305
    expired_sig = sign_webhook_payload(raw_body, timestamp=old_ts)
    resp_old = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": expired_sig, "Content-Type": "application/json"},
    )
    assert resp_old.status_code == 401
    assert resp_old.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_EXPIRED"

    # 3. Valid signature -> 200 processed
    valid_sig = sign_webhook_payload(raw_body)
    resp_ok = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": valid_sig, "Content-Type": "application/json"},
    )
    assert resp_ok.status_code == 200
    assert resp_ok.json()["status"] == "processed"
    assert resp_ok.json()["payment_status"] == "PAID"

    # 4. Replayed same event_id -> 200 already_processed (idempotent)
    resp_replay = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": sign_webhook_payload(raw_body), "Content-Type": "application/json"},
    )
    assert resp_replay.status_code == 200
    assert resp_replay.json()["status"] == "already_processed"


@pytest.mark.asyncio
async def test_parallel_offer_acceptance_race_single_winner(client: AsyncClient) -> None:
    """Two riders concurrently accepting offers for the same order must yield exactly 1 winner."""
    actors = await seed_actors(client, riders=2, capacity=2)
    order = await create_paid_ready_order(client, actors, f"race-{uuid.uuid4().hex}")
    order_uuid = uuid.UUID(order["id"])

    # Wait briefly for worker or ensure offers exist for both riders to simulate dual-offer race
    rider_a = actors["riders"][0]
    rider_b = actors["riders"][1]

    # Wait until worker processes queue (or clear existing pending and seed 2 competing PENDING offers)
    await asyncio.sleep(0.4)
    factory = get_session_factory()
    async with factory() as db:
        existing_res = await db.execute(
            select(DispatchOffer).where(DispatchOffer.order_id == order_uuid)
        )
        existing_offers = existing_res.scalars().all()
        offers_by_rider = {str(o.rider_id): str(o.id) for o in existing_offers}

        now = datetime.now(timezone.utc)
        for r in (rider_a, rider_b):
            if r["id"] not in offers_by_rider:
                oid = uuid.uuid4()
                db.add(
                    DispatchOffer(
                        id=oid,
                        order_id=order_uuid,
                        rider_id=uuid.UUID(r["id"]),
                        status=OfferStatus.PENDING,
                        expires_at=now + timedelta(seconds=30),
                    )
                )
                offers_by_rider[r["id"]] = str(oid)
        await db.commit()

    resp_a, resp_b = await asyncio.gather(
        client.post(
            f"/api/riders/{rider_a['id']}/offers/{offers_by_rider[rider_a['id']]}/accept",
            headers={"Authorization": f"Bearer {rider_a['token']}"},
        ),
        client.post(
            f"/api/riders/{rider_b['id']}/offers/{offers_by_rider[rider_b['id']]}/accept",
            headers={"Authorization": f"Bearer {rider_b['token']}"},
        ),
    )

    codes = sorted([resp_a.status_code, resp_b.status_code])
    assert codes == [200, 409], f"Expected [200, 409], got {codes}: {resp_a.text} | {resp_b.text}"

    # Verify DB integrity: 1 accepted offer, 1 assigned rider, active_orders == 1
    async with factory() as db:
        ord_obj = (await db.execute(select(Order).where(Order.id == order_uuid))).scalar_one()
        assert ord_obj.assigned_rider_id is not None
        accepted_offers = (
            await db.execute(
                select(DispatchOffer).where(
                    DispatchOffer.order_id == order_uuid,
                    DispatchOffer.status == OfferStatus.ACCEPTED,
                )
            )
        ).scalars().all()
        assert len(accepted_offers) == 1
        assert accepted_offers[0].rider_id == ord_obj.assigned_rider_id


@pytest.mark.asyncio
async def test_parallel_rider_capacity_race(client: AsyncClient) -> None:
    """Worker respects active+pending <= capacity, and concurrent accepts on capacity=1 allow at most 1."""
    actors = await seed_actors(client, riders=1, capacity=1)
    rider = actors["riders"][0]

    order1 = await create_paid_ready_order(client, actors, f"cap1-{uuid.uuid4().hex}")
    order2 = await create_paid_ready_order(client, actors, f"cap2-{uuid.uuid4().hex}")

    # Wait briefly for worker: since capacity=1, rider must have AT MOST 1 PENDING offer
    offers: list[dict] = []
    for _ in range(20):
        poll = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        assert poll.status_code == 200
        offers = poll.json()["offers"]
        if len(offers) >= 1:
            break
        await asyncio.sleep(0.15)
    await asyncio.sleep(0.4)
    poll_again = await client.get(
        f"/api/riders/{rider['id']}/offers",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    offers = poll_again.json()["offers"]
    assert len(offers) == 1, f"Expected strict capacity=1 limit on pending offers, got {offers}"

    # Seed a 2nd competing PENDING offer for the other order to exercise concurrent /accept capacity race
    other_order_id = order2["id"] if offers[0]["order_id"] == order1["id"] else order1["id"]
    factory = get_session_factory()
    extra_offer_id = uuid.uuid4()
    async with factory() as db:
        db.add(
            DispatchOffer(
                id=extra_offer_id,
                order_id=uuid.UUID(other_order_id),
                rider_id=uuid.UUID(rider["id"]),
                status=OfferStatus.PENDING,
                expires_at=datetime.now(timezone.utc) + timedelta(seconds=30),
            )
        )
        await db.commit()

    r1, r2 = await asyncio.gather(
        client.post(
            f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        ),
        client.post(
            f"/api/riders/{rider['id']}/offers/{extra_offer_id}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        ),
    )

    codes = sorted([r1.status_code, r2.status_code])
    assert codes == [200, 409], f"Expected [200, 409], got {codes}: {r1.text} | {r2.text}"

    factory = get_session_factory()
    async with factory() as db:
        rider_row = (
            await db.execute(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))
        ).scalar_one()
        assert rider_row.active_orders == 1


@pytest.mark.asyncio
async def test_expired_offer_rejected_and_reaper_redispatches(client: AsyncClient) -> None:
    """Expired offers must return 409 on accept, and reaper must re-enqueue for the next rider."""
    actors = await seed_actors(client, riders=2, capacity=2)
    order = await create_paid_ready_order(client, actors, f"exp-{uuid.uuid4().hex}")
    order_uuid = uuid.UUID(order["id"])

    # Wait for first offer
    first_offer = None
    first_rider = None
    for _ in range(20):
        for r in actors["riders"]:
            poll = await client.get(
                f"/api/riders/{r['id']}/offers",
                headers={"Authorization": f"Bearer {r['token']}"},
            )
            if poll.json()["offers"]:
                first_offer = poll.json()["offers"][0]
                first_rider = r
                break
        if first_offer:
            break
        await asyncio.sleep(0.15)

    assert first_offer is not None and first_rider is not None

    # Force expires_at into the past in DB and test direct accept rejection -> 409
    factory = get_session_factory()
    past = datetime.now(timezone.utc) - timedelta(seconds=5)
    async with factory() as db:
        offer_obj = (
            await db.execute(
                select(DispatchOffer).where(DispatchOffer.id == uuid.UUID(first_offer["offer_id"]))
            )
        ).scalar_one()
        offer_obj.expires_at = past
        await db.commit()

    exp_accept = await client.post(
        f"/api/riders/{first_rider['id']}/offers/{first_offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {first_rider['token']}"},
    )
    assert exp_accept.status_code == 409
    assert exp_accept.json()["error"]["code"] == "OFFER_EXPIRED"

    # Now create another expired offer for rider 0 and let reaper expire & re-enqueue to rider 1
    second_rider = [r for r in actors["riders"] if r["id"] != first_rider["id"]][0]
    async with factory() as db:
        # Reset order offers so reaper triggers fresh dispatch to next nearest rider
        o_res = await db.execute(
            select(DispatchOffer).where(DispatchOffer.id == uuid.UUID(first_offer["offer_id"]))
        )
        o_obj = o_res.scalar_one()
        o_obj.status = OfferStatus.PENDING
        o_obj.expires_at = past
        await db.commit()

    # Wait up to 4s for background reaper (2s interval) + worker to re-offer to second_rider
    reassigned_offer = None
    for _ in range(30):
        poll2 = await client.get(
            f"/api/riders/{second_rider['id']}/offers",
            headers={"Authorization": f"Bearer {second_rider['token']}"},
        )
        if poll2.json()["offers"]:
            reassigned_offer = poll2.json()["offers"][0]
            break
        await asyncio.sleep(0.2)

    assert reassigned_offer is not None, "Reaper did not re-enqueue order to the next nearest rider"
    assert reassigned_offer["order_id"] == order["id"]


@pytest.mark.asyncio
async def test_full_lifecycle_state_machine_and_support_and_rate_headers(client: AsyncClient) -> None:
    actors = await seed_actors(client, riders=1, capacity=2)
    customer = actors["customers"][0]
    rider = actors["riders"][0]
    order = await create_paid_ready_order(client, actors, f"life-{uuid.uuid4().hex}")

    # Rate-limit headers present on /api/* responses
    get_resp = await client.get(
        f"/api/orders/{order['id']}",
        headers={"Authorization": f"Bearer {customer['token']}"},
    )
    assert get_resp.status_code == 200
    assert "X-RateLimit-Limit" in get_resp.headers
    assert "X-RateLimit-Remaining" in get_resp.headers
    assert "X-RateLimit-Reset" in get_resp.headers

    # Illegal transition READY -> DELIVERED without PICKED_UP -> 409
    illegal = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert illegal.status_code == 409

    # Wait for offer and accept
    offers = []
    for _ in range(20):
        poll = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        offers = poll.json()["offers"]
        if offers:
            break
        await asyncio.sleep(0.15)
    assert offers

    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200
    assert acc.json()["active_orders"] == 1

    # Ping rider location
    ping = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.975, "lng": 77.597},
    )
    assert ping.status_code == 200
    assert ping.json()["published_orders"] == 1

    # AI support grounded check
    sup = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {customer['token']}"},
        json={"order_id": order["id"], "question": "Where is my order?"},
    )
    assert sup.status_code == 200
    sup_data = sup.json()
    assert sup_data["delay_classification"] == "AWAITING_RIDER_PICKUP"
    assert "get_order_status" in sup_data["tool_calls_executed"]

    # PICKED_UP -> DELIVERED
    pu = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert pu.status_code == 200

    dl = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert dl.status_code == 200

    # Verify rider active_orders decremented back to 0
    factory = get_session_factory()
    async with factory() as db:
        rider_row = (
            await db.execute(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))
        ).scalar_one()
        assert rider_row.active_orders == 0


@pytest.mark.asyncio
async def test_sse_tracking_and_rate_limit_429(client: AsyncClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify SSE stream emits initial snapshot + Redis Pub/Sub updates and rate limiter enforces 429."""
    actors = await seed_actors(client, riders=1, capacity=2)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    order = await create_paid_ready_order(client, actors, f"sse-{uuid.uuid4().hex}")

    # Stream SSE while transitioning order to CANCELLED in background so stream receives live Pub/Sub event and closes
    async def trigger_terminal_update() -> None:
        await asyncio.sleep(0.2)
        await client.post(
            f"/api/orders/{order['id']}/status",
            headers={"Authorization": f"Bearer {restaurant['token']}"},
            json={"status": "CANCELLED", "reason": "Test SSE terminal event"},
        )

    events: list[dict] = []
    trigger_task = asyncio.create_task(trigger_terminal_update())
    async with client.stream(
        "GET",
        f"/api/orders/{order['id']}/track?token={customer['token']}",
    ) as stream:
        assert stream.status_code == 200
        async for line in stream.aiter_lines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    await trigger_task

    assert len(events) >= 2
    assert events[0]["order_id"] == order["id"]
    assert events[0]["status"] == "READY"
    assert events[-1]["status"] == "CANCELLED"

    # Test sliding-window rate limiter enforces 429 with X-RateLimit headers
    await get_redis().delete(f"ratelimit:actor:{customer['id']}")
    monkeypatch.setenv("RATE_LIMIT_REQUESTS", "2")
    get_settings.cache_clear()
    try:
        r1 = await client.get(
            f"/api/orders/{order['id']}",
            headers={"Authorization": f"Bearer {customer['token']}"},
        )
        r2 = await client.get(
            f"/api/orders/{order['id']}",
            headers={"Authorization": f"Bearer {customer['token']}"},
        )
        r3 = await client.get(
            f"/api/orders/{order['id']}",
            headers={"Authorization": f"Bearer {customer['token']}"},
        )
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r3.status_code == 429
        assert r3.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"
        assert r3.headers["X-RateLimit-Remaining"] == "0"
    finally:
        monkeypatch.delenv("RATE_LIMIT_REQUESTS", raising=False)
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_sse_60_concurrent_streams_do_not_exhaust_db_pool() -> None:
    """Opening 60 simultaneous live TCP SSE streams (> 40 DB pool limit) must not block normal GET queries."""
    import socket
    import uvicorn
    from app.main import create_app

    # Pick an ephemeral localhost port and run real Uvicorn so SSE streams stay open concurrently
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    app = create_app()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())

    try:
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=15.0,
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=100),
        ) as live_client:
            for _ in range(30):
                try:
                    if (await live_client.get("/health")).status_code == 200:
                        break
                except Exception:
                    await asyncio.sleep(0.1)

            actors = await seed_actors(live_client, riders=1, capacity=2)
            customer = actors["customers"][0]
            restaurant = actors["restaurants"][0]
            order = await create_paid_ready_order(live_client, actors, f"pool60-{uuid.uuid4().hex}")

            opened_events: list[dict] = []
            ready_barrier = asyncio.Event()

            async def hold_sse() -> None:
                async with live_client.stream(
                    "GET",
                    f"/api/orders/{order['id']}/track?token={customer['token']}",
                ) as stream:
                    assert stream.status_code == 200
                    async for line in stream.aiter_lines():
                        if line.startswith("data: "):
                            opened_events.append(json.loads(line[6:]))
                            if len(opened_events) >= 60:
                                ready_barrier.set()

            tasks = [asyncio.create_task(hold_sse()) for _ in range(60)]
            await asyncio.wait_for(ready_barrier.wait(), timeout=10.0)
            assert len(opened_events) == 60

            # Normal DB-backed GET must still return 200 immediately without pool exhaustion
            get_resp = await asyncio.wait_for(
                live_client.get(
                    f"/api/orders/{order['id']}",
                    headers={"Authorization": f"Bearer {customer['token']}"},
                ),
                timeout=3.0,
            )
            assert get_resp.status_code == 200

            # Trigger terminal event so all 60 SSE streams exit cleanly
            await live_client.post(
                f"/api/orders/{order['id']}/status",
                headers={"Authorization": f"Bearer {restaurant['token']}"},
                json={"status": "CANCELLED", "reason": "Close 60 SSE test streams"},
            )
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=10.0)
    finally:
        server.should_exit = True
        await asyncio.wait_for(server_task, timeout=10.0)


@pytest.mark.asyncio
async def test_admin_self_registration_rejected(client: AsyncClient) -> None:
    """POST /api/auth/register must reject self-registration with role=admin."""
    resp = await client.post(
        "/api/auth/register",
        json={
            "name": "Sneaky Admin",
            "email": f"admin-{uuid.uuid4().hex}@test.local",
            "password": "password123",
            "role": "admin",
        },
    )
    assert resp.status_code == 403
    assert resp.json()["error"]["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_webhook_underpayment_rejected_and_late_failed_cannot_overwrite_paid(
    client: AsyncClient,
) -> None:
    """Underpayment must fail with 400 and late payment.failed must not downgrade PAID."""
    actors = await seed_actors(client, riders=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]

    order_resp = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {customer['token']}",
            "Idempotency-Key": f"amt-{uuid.uuid4().hex}",
        },
        json={
            "restaurant_id": restaurant["id"],
            "total": 500.0,
            "delivery_lat": 12.972,
            "delivery_lng": 77.595,
        },
    )
    assert order_resp.status_code == 201
    order_id = order_resp.json()["id"]

    # 1. Underpayment (1 vs 500) -> 400 and order remains PENDING
    under_raw = json.dumps(
        {
            "id": f"evt_under_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 1.0},
        }
    ).encode("utf-8")
    under_resp = await client.post(
        "/api/payments/webhook",
        content=under_raw,
        headers={"X-Signature": sign_webhook_payload(under_raw), "Content-Type": "application/json"},
    )
    assert under_resp.status_code == 400
    assert under_resp.json()["error"]["code"] == "PAYMENT_AMOUNT_MISMATCH"

    chk1 = await client.get(
        f"/api/orders/{order_id}",
        headers={"Authorization": f"Bearer {customer['token']}"},
    )
    assert chk1.json()["payment_status"] == "PENDING"

    # 2. Full payment (500) -> PAID
    paid_raw = json.dumps(
        {
            "id": f"evt_paid_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 500.0},
        }
    ).encode("utf-8")
    paid_resp = await client.post(
        "/api/payments/webhook",
        content=paid_raw,
        headers={"X-Signature": sign_webhook_payload(paid_raw), "Content-Type": "application/json"},
    )
    assert paid_resp.status_code == 200
    assert paid_resp.json()["payment_status"] == "PAID"

    # 3. Late payment.failed must NOT overwrite PAID
    fail_raw = json.dumps(
        {
            "id": f"evt_fail_{uuid.uuid4().hex}",
            "type": "payment.failed",
            "data": {"order_id": order_id},
        }
    ).encode("utf-8")
    fail_resp = await client.post(
        "/api/payments/webhook",
        content=fail_raw,
        headers={"X-Signature": sign_webhook_payload(fail_raw), "Content-Type": "application/json"},
    )
    assert fail_resp.status_code == 200
    assert fail_resp.json()["payment_status"] == "PAID"

    chk2 = await client.get(
        f"/api/orders/{order_id}",
        headers={"Authorization": f"Bearer {customer['token']}"},
    )
    assert chk2.json()["payment_status"] == "PAID"


@pytest.mark.asyncio
async def test_expired_offer_cooldown_allows_redelivery_and_never_gets_stuck(
    client: AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the only nearby rider lets an offer expire, cooldown expiry makes them eligible again."""
    monkeypatch.setenv("OFFER_COOLDOWN_SECONDS", "2")
    get_settings.cache_clear()
    try:
        actors = await seed_actors(client, riders=1, capacity=2)
        rider = actors["riders"][0]
        order = await create_paid_ready_order(client, actors, f"cool-{uuid.uuid4().hex}")
        order_uuid = uuid.UUID(order["id"])

        # Wait for initial offer
        first_offer_id = None
        for _ in range(20):
            poll = await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            if poll.json()["offers"]:
                first_offer_id = poll.json()["offers"][0]["offer_id"]
                break
            await asyncio.sleep(0.15)
        assert first_offer_id is not None

        # Simulate expired offer whose cooldown (2s) already elapsed
        factory = get_session_factory()
        past_cooldown = datetime.now(timezone.utc) - timedelta(seconds=5)
        async with factory() as db:
            offer_obj = (
                await db.execute(
                    select(DispatchOffer).where(DispatchOffer.id == uuid.UUID(first_offer_id))
                )
            ).scalar_one()
            offer_obj.expires_at = past_cooldown
            await db.commit()

        # Reaper marks it EXPIRED and worker re-offers to same rider once cooldown elapsed
        new_offer_id = None
        for _ in range(30):
            poll2 = await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            if poll2.json()["offers"]:
                cand = poll2.json()["offers"][0]["offer_id"]
                if cand != first_offer_id:
                    new_offer_id = cand
                    break
            await asyncio.sleep(0.2)

        assert new_offer_id is not None, "Order got stuck permanently after sole rider expired"
    finally:
        monkeypatch.delenv("OFFER_COOLDOWN_SECONDS", raising=False)
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_accept_vs_cancel_race_zero_deadlocks(client: AsyncClient) -> None:
    """Concurrent accept and cancel on the same order must never deadlock or return 500."""
    actors = await seed_actors(client, riders=2, capacity=5)
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]

    for i in range(15):
        order = await create_paid_ready_order(client, actors, f"ac-{i}-{uuid.uuid4().hex}")
        order_uuid = uuid.UUID(order["id"])

        # Ensure a pending offer exists for rider
        offer_id = None
        for _ in range(15):
            poll = await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            match = [o for o in poll.json()["offers"] if o["order_id"] == order["id"]]
            if match:
                offer_id = match[0]["offer_id"]
                break
            await asyncio.sleep(0.1)

        if offer_id is None:
            factory = get_session_factory()
            async with factory() as db:
                oid = uuid.uuid4()
                db.add(
                    DispatchOffer(
                        id=oid,
                        order_id=order_uuid,
                        rider_id=uuid.UUID(rider["id"]),
                        status=OfferStatus.PENDING,
                        expires_at=datetime.now(timezone.utc) + timedelta(seconds=30),
                    )
                )
                await db.commit()
                offer_id = str(oid)

        acc_resp, can_resp = await asyncio.gather(
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            ),
            client.post(
                f"/api/orders/{order['id']}/status",
                headers={"Authorization": f"Bearer {restaurant['token']}"},
                json={"status": "CANCELLED", "reason": "Concurrent cancel race"},
            ),
        )
        assert acc_resp.status_code != 500, acc_resp.text
        assert can_resp.status_code != 500, can_resp.text
        assert {acc_resp.status_code, can_resp.status_code} in (
            {200, 409},
            {200, 200},  # Accept wins first, then restaurant cancels READY order
        ), f"Unexpected statuses: {acc_resp.status_code}, {can_resp.status_code}"


@pytest.mark.asyncio
async def test_restaurant_aware_eta_before_pickup_and_ai_tool_ownership(
    client: AsyncClient,
) -> None:
    """ETA before PICKED_UP includes rider->restaurant->customer, and AI tools enforce ownership."""
    from app.auth import ActorContext
    from app.models import UserRole
    from app.services.ai_support import get_order_status_tool, get_rider_location_tool

    # Seed two separate customers & 1 restaurant + 1 rider
    r_seed = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 2,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    actors = r_seed.json()
    cust_a, cust_b = actors["customers"][0], actors["customers"][1]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Place customer A's order ~1.5 km away from restaurant
    drop_lat = round(rest["lat"] + 0.013, 6)
    drop_lng = round(rest["lng"], 6)
    create_resp = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {cust_a['token']}",
            "Idempotency-Key": f"eta-{uuid.uuid4().hex}",
        },
        json={
            "restaurant_id": rest["id"],
            "total": 400.0,
            "delivery_lat": drop_lat,
            "delivery_lng": drop_lng,
        },
    )
    order = create_resp.json()

    raw_wh = json.dumps(
        {
            "id": f"evt_eta_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": 400.0},
        }
    ).encode("utf-8")
    await client.post(
        "/api/payments/webhook",
        content=raw_wh,
        headers={"X-Signature": sign_webhook_payload(raw_wh), "Content-Type": "application/json"},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )

    # Rider accepts offer
    offer_id = None
    for _ in range(20):
        poll = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        if poll.json()["offers"]:
            offer_id = poll.json()["offers"][0]["offer_id"]
            break
        await asyncio.sleep(0.15)
    assert offer_id is not None
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Place rider right at customer's drop address! Before PICKED_UP, ETA must route via restaurant (> 4 min)
    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": drop_lat, "lng": drop_lng},
    )

    # Stream SSE through PICKED_UP -> DELIVERED so we observe both pre-pickup and post-pickup ETAs
    async def advance_to_delivered() -> None:
        await asyncio.sleep(0.2)
        await client.post(
            f"/api/orders/{order['id']}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "PICKED_UP"},
        )
        await asyncio.sleep(0.2)
        await client.post(
            f"/api/orders/{order['id']}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "DELIVERED"},
        )

    eta_events: list[dict] = []
    adv_task = asyncio.create_task(advance_to_delivered())
    async with client.stream(
        "GET",
        f"/api/orders/{order['id']}/track?token={cust_a['token']}",
    ) as stream:
        async for line in stream.aiter_lines():
            if line.startswith("data: "):
                eta_events.append(json.loads(line[6:]))
    await adv_task

    pre_pickup = [e for e in eta_events if e.get("status") == "READY"]
    post_pickup = [e for e in eta_events if e.get("status") == "PICKED_UP"]
    assert pre_pickup and pre_pickup[0]["eta_minutes"] > 4.0, f"ETA ignored restaurant leg: {pre_pickup}"
    assert pre_pickup[0]["distance_km"] > 2.0, f"Distance ignored restaurant leg: {pre_pickup}"
    assert post_pickup and post_pickup[0]["eta_minutes"] == 0.5, f"Post-pickup ETA expected 0.5: {post_pickup}"

    # AI tool ownership check: customer B cannot inspect customer A's order or rider
    factory = get_session_factory()
    async with factory() as db:
        actor_b = ActorContext(id=uuid.UUID(cust_b["id"]), role=UserRole.customer, email="b@test.local")
        denied_order = await get_order_status_tool(db, order["id"], actor=actor_b)
        denied_rider = await get_rider_location_tool(db, rider["id"], actor=actor_b)
        assert denied_order["found"] is False
        assert denied_rider["found"] is False

    # Ops bulk delay endpoint returns active order delay classification (create one active order to inspect)
    await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {cust_a['token']}",
            "Idempotency-Key": f"ops-{uuid.uuid4().hex}",
        },
        json={
            "restaurant_id": rest["id"],
            "total": 199.0,
            "delivery_lat": drop_lat,
            "delivery_lng": drop_lng,
        },
    )
    delays_resp = await client.get(
        "/api/support/delays",
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert delays_resp.status_code == 200
    assert delays_resp.json()["total_active"] >= 1


@pytest.mark.asyncio
async def test_startup_admin_seed_idempotent_login_and_delays_access(
    client: AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Startup admin seed from ADMIN_EMAIL/ADMIN_PASSWORD is idempotent, can log in, and read /api/support/delays."""
    from app.auth import ensure_seeded_admin
    from app.config import normalize_async_database_url

    assert (
        normalize_async_database_url("postgres://user:pw@host:5432/db?sslmode=require")
        == "postgresql+asyncpg://user:pw@host:5432/db?ssl=require"
    )
    assert (
        normalize_async_database_url("postgresql://user:pw@host:5432/db")
        == "postgresql+asyncpg://user:pw@host:5432/db"
    )

    admin_email = f"ops-admin-{uuid.uuid4().hex[:6]}@tomatolive.local"
    admin_pw = "SuperStrongAdminPass!2026"
    monkeypatch.setenv("ADMIN_EMAIL", admin_email)
    monkeypatch.setenv("ADMIN_PASSWORD", admin_pw)
    get_settings.cache_clear()
    try:
        created_first = await ensure_seeded_admin()
        created_second = await ensure_seeded_admin()
        assert created_first is True
        assert created_second is False

        login_resp = await client.post(
            "/api/auth/login",
            json={"email": admin_email, "password": admin_pw},
        )
        assert login_resp.status_code == 200, login_resp.text
        token = login_resp.json()["access_token"]
        assert login_resp.json()["role"] == "admin"

        delays_resp = await client.get(
            "/api/support/delays",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert delays_resp.status_code == 200, delays_resp.text
        assert "orders" in delays_resp.json()
    finally:
        monkeypatch.delenv("ADMIN_EMAIL", raising=False)
        monkeypatch.delenv("ADMIN_PASSWORD", raising=False)
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_route_batching_surge_dispatch_and_ai_without_order_id(
    client: AsyncClient,
) -> None:
    """Verify 2-order route batching, surge-expanded radius dispatch, metrics, and AI lookup without order_id."""
    actors = await seed_actors(client, riders=2, capacity=2)
    customer = actors["customers"][0]
    rest = actors["restaurants"][0]
    r0, r1 = actors["riders"][0], actors["riders"][1]

    # Position r0 close to restaurant, r1 further (1.1 km away)
    await client.post(
        f"/api/riders/{r0['id']}/location",
        headers={"Authorization": f"Bearer {r0['token']}"},
        json={"lat": rest["lat"], "lng": rest["lng"]},
    )
    await client.post(
        f"/api/riders/{r1['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": round(rest["lat"] + 0.01, 6), "lng": rest["lng"]},
    )

    # Order 1 -> goes to nearest r0; r0 accepts (active_orders=1)
    order1 = await create_paid_ready_order(client, actors, f"batch1-{uuid.uuid4().hex}")
    o1_offer = None
    for _ in range(20):
        poll = await client.get(
            f"/api/riders/{r0['id']}/offers",
            headers={"Authorization": f"Bearer {r0['token']}"},
        )
        if poll.json()["offers"]:
            o1_offer = poll.json()["offers"][0]
            break
        await asyncio.sleep(0.1)
    assert o1_offer is not None
    await client.post(
        f"/api/riders/{r0['id']}/offers/{o1_offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r0['token']}"},
    )

    # Order 2 at same restaurant & compatible drop -> batched onto r0 even with r1 slightly moved away
    await client.post(
        f"/api/riders/{r0['id']}/location",
        headers={"Authorization": f"Bearer {r0['token']}"},
        json={"lat": round(rest["lat"] + 0.008, 6), "lng": rest["lng"]},
    )
    order2 = await create_paid_ready_order(client, actors, f"batch2-{uuid.uuid4().hex}")
    o2_offer = None
    for _ in range(20):
        poll = await client.get(
            f"/api/riders/{r0['id']}/offers",
            headers={"Authorization": f"Bearer {r0['token']}"},
        )
        if poll.json()["offers"]:
            o2_offer = poll.json()["offers"][0]
            break
        await asyncio.sleep(0.1)
    assert o2_offer is not None, "Expected compatible Order 2 to be batched onto r0"
    acc2 = await client.post(
        f"/api/riders/{r0['id']}/offers/{o2_offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r0['token']}"},
    )
    assert acc2.status_code == 200
    assert acc2.json()["active_orders"] == 2

    # Check bonus metrics endpoint reports batched rider and surge zones
    metrics = await client.get(
        "/api/dispatch/metrics",
        headers={"Authorization": f"Bearer {customer['token']}"},
    )
    assert metrics.status_code == 200
    mdata = metrics.json()
    assert mdata["batched_riders"] >= 1
    assert isinstance(mdata["surge_zones"], list) and len(mdata["surge_zones"]) >= 1

    # AI support without order_id still resolves customer's recent order
    sup = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {customer['token']}"},
        json={"question": "Where is my order?"},
    )
    assert sup.status_code == 200
    assert sup.json()["order_id"] in (order1["id"], order2["id"])
    assert "get_my_recent_orders" in sup.json()["tool_calls_executed"]
