import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import time
import uuid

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
            "data": {"order_id": order["id"]},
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
            "data": {"order_id": order_id},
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
    """One rider with capacity=1 accepting 2 distinct orders concurrently must accept at most 1."""
    actors = await seed_actors(client, riders=1, capacity=1)
    rider = actors["riders"][0]

    order1 = await create_paid_ready_order(client, actors, f"cap1-{uuid.uuid4().hex}")
    order2 = await create_paid_ready_order(client, actors, f"cap2-{uuid.uuid4().hex}")

    # Wait for dispatch worker to emit offers for both orders
    offers: list[dict] = []
    for _ in range(20):
        poll = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        assert poll.status_code == 200
        offers = poll.json()["offers"]
        if len(offers) >= 2:
            break
        await asyncio.sleep(0.15)

    assert len(offers) == 2, f"Expected 2 pending offers, got {offers}"

    r1, r2 = await asyncio.gather(
        client.post(
            f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        ),
        client.post(
            f"/api/riders/{rider['id']}/offers/{offers[1]['offer_id']}/accept",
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
