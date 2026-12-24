"""Load and concurrency simulator for Tomato Live.

Spawns 100 riders and 200-300 orders over 2 minutes against a live Tomato Live
server (including riders that ignore offers or accept late, plus optional
concurrent SSE streams) and asserts ZERO double assignments, ZERO riders over
capacity, and ZERO HTTP 500s.
"""

import argparse
import asyncio
from collections import Counter
import hashlib
import hmac
import json
import os
import random
import time
import uuid

import httpx


def sign_webhook(raw_body: bytes, secret: str) -> str:
    ts = int(time.time())
    signed = f"{ts}.".encode("utf-8") + raw_body
    sig = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


async def timed_request(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    latencies_ms: list[float],
    stats: Counter,
    **kwargs,
) -> httpx.Response:
    t0 = time.perf_counter()
    resp = await client.request(method, url, **kwargs)
    latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    if resp.status_code >= 500:
        stats["http_500s"] += 1
    return resp


async def rider_loop(
    client: httpx.AsyncClient,
    rider: dict,
    mode: str,
    offer_timeout_seconds: float,
    stop_at: float,
    producer_done: asyncio.Event,
    accepted_by_order: dict[str, list[str]],
    accept_lock: asyncio.Lock,
    latencies_ms: list[float],
    stats: Counter,
) -> None:
    lat = rider["lat"]
    lng = rider["lng"]
    headers = {"Authorization": f"Bearer {rider['token']}"}
    active_orders: list[dict] = []
    held_late_offers: list[tuple[dict, float]] = []
    drain_until: float | None = None

    while True:
        now = time.monotonic()
        if producer_done.is_set() and drain_until is None:
            drain_until = max(stop_at, now + 15.0)
        can_poll = (not producer_done.is_set()) or (drain_until is not None and now < drain_until)
        hard_stop = drain_until is not None and now >= drain_until + 15.0
        if hard_stop or (not can_poll and not active_orders and not held_late_offers):
            break

        try:
            # 1. Heartbeat / location ping
            lat += random.uniform(-0.0004, 0.0004)
            lng += random.uniform(-0.0004, 0.0004)
            ping = await timed_request(
                client,
                "POST",
                f"/api/riders/{rider['id']}/location",
                latencies_ms,
                stats,
                headers=headers,
                json={"lat": round(lat, 6), "lng": round(lng, 6)},
            )
            if ping.status_code == 200:
                stats["location_pings"] += 1

            # 2. Attempt any late-held offers after expiration window
            still_waiting: list[tuple[dict, float]] = []
            for held_offer, fire_at in held_late_offers:
                if now >= fire_at:
                    late_resp = await timed_request(
                        client,
                        "POST",
                        f"/api/riders/{rider['id']}/offers/{held_offer['offer_id']}/accept",
                        latencies_ms,
                        stats,
                        headers=headers,
                    )
                    if late_resp.status_code == 409:
                        stats["late_accept_rejected_409"] += 1
                    elif late_resp.status_code == 200:
                        # Offer had not expired yet on server; track normally
                        stats["offers_accepted"] += 1
                        if late_resp.json().get("active_orders", 0) > rider["capacity"]:
                            stats["over_capacity_violations"] += 1
                        oid = held_offer["order_id"]
                        async with accept_lock:
                            accepted_by_order.setdefault(oid, []).append(rider["id"])
                        active_orders.append({"id": oid, "step": "ASSIGNED", "ticks": 0})
                elif can_poll:
                    still_waiting.append((held_offer, fire_at))
            held_late_offers = still_waiting

            # 3. Poll and handle offers according to rider mode
            if can_poll and mode != "ignore":
                poll = await timed_request(
                    client,
                    "GET",
                    f"/api/riders/{rider['id']}/offers",
                    latencies_ms,
                    stats,
                    headers=headers,
                )
                if poll.status_code == 200:
                    for offer in poll.json().get("offers", []):
                        if mode == "late" and len(held_late_offers) < 2:
                            already = any(
                                o["offer_id"] == offer["offer_id"] for o, _ in held_late_offers
                            )
                            if not already:
                                held_late_offers.append(
                                    (offer, now + offer_timeout_seconds + 2.0)
                                )
                                stats["offers_held_late"] += 1
                            continue

                        acc = await timed_request(
                            client,
                            "POST",
                            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                            latencies_ms,
                            stats,
                            headers=headers,
                        )
                        if acc.status_code == 200:
                            stats["offers_accepted"] += 1
                            if acc.json().get("active_orders", 0) > rider["capacity"]:
                                stats["over_capacity_violations"] += 1
                            oid = offer["order_id"]
                            async with accept_lock:
                                accepted_by_order.setdefault(oid, []).append(rider["id"])
                            active_orders.append({"id": oid, "step": "ASSIGNED", "ticks": 0})
                        elif acc.status_code == 409:
                            stats["accept_conflicts_409"] += 1
            elif can_poll and mode == "ignore":
                poll = await timed_request(
                    client,
                    "GET",
                    f"/api/riders/{rider['id']}/offers",
                    latencies_ms,
                    stats,
                    headers=headers,
                )
                if poll.status_code == 200 and poll.json().get("offers"):
                    stats["offers_ignored"] += len(poll.json()["offers"])

            # 4. Advance assigned orders through PICKED_UP -> DELIVERED
            remaining = []
            for item in active_orders:
                item["ticks"] += 1
                item["retries"] = item.get("retries", 0)
                if item["step"] == "ASSIGNED" and item["ticks"] >= 1:
                    pu = await timed_request(
                        client,
                        "POST",
                        f"/api/orders/{item['id']}/status",
                        latencies_ms,
                        stats,
                        headers=headers,
                        json={"status": "PICKED_UP"},
                    )
                    if pu.status_code == 200:
                        item["step"] = "PICKED_UP"
                        item["retries"] = 0
                        stats["picked_up"] += 1
                        remaining.append(item)
                    elif item["retries"] < 5:
                        item["retries"] += 1
                        remaining.append(item)
                elif item["step"] == "PICKED_UP" and item["ticks"] >= 2:
                    dl = await timed_request(
                        client,
                        "POST",
                        f"/api/orders/{item['id']}/status",
                        latencies_ms,
                        stats,
                        headers=headers,
                        json={"status": "DELIVERED"},
                    )
                    if dl.status_code == 200:
                        stats["delivered"] += 1
                    elif item["retries"] < 5:
                        item["retries"] += 1
                        remaining.append(item)
                else:
                    remaining.append(item)
            active_orders = remaining

        except Exception:
            stats["rider_errors"] += 1

        await asyncio.sleep(random.uniform(0.4, 0.9))


async def order_producer(
    client: httpx.AsyncClient,
    actors: dict,
    total_orders: int,
    duration_seconds: float,
    webhook_secret: str,
    created_orders: dict[str, str],
    latencies_ms: list[float],
    stats: Counter,
) -> None:
    customers = actors["customers"]
    restaurants = actors["restaurants"]
    interval = max(0.02, (duration_seconds * 0.75) / max(total_orders, 1))
    sem = asyncio.Semaphore(15)

    async def place_and_ready(idx: int) -> None:
        async with sem:
            cust = customers[idx % len(customers)]
            rest = restaurants[idx % len(restaurants)]
            c_headers = {
                "Authorization": f"Bearer {cust['token']}",
                "Idempotency-Key": f"sim-{idx}-{uuid.uuid4().hex[:8]}",
            }
            r_headers = {"Authorization": f"Bearer {rest['token']}"}
            order_total = round(random.uniform(149.0, 899.0), 2)

            try:
                resp = await timed_request(
                    client,
                    "POST",
                    "/api/orders",
                    latencies_ms,
                    stats,
                    headers=c_headers,
                    json={
                        "restaurant_id": rest["id"],
                        "total": order_total,
                        "delivery_lat": round(rest["lat"] + random.uniform(-0.015, 0.015), 6),
                        "delivery_lng": round(rest["lng"] + random.uniform(-0.015, 0.015), 6),
                    },
                )
            except httpx.TransportError:
                resp = await timed_request(
                    client,
                    "POST",
                    "/api/orders",
                    latencies_ms,
                    stats,
                    headers=c_headers,
                    json={
                        "restaurant_id": rest["id"],
                        "total": order_total,
                        "delivery_lat": round(rest["lat"] + random.uniform(-0.015, 0.015), 6),
                        "delivery_lng": round(rest["lng"] + random.uniform(-0.015, 0.015), 6),
                    },
                )
            if resp.status_code not in (200, 201):
                stats["order_create_failures"] += 1
                return

            order = resp.json()
            oid = order["id"]
            created_orders[oid] = cust["token"]
            stats["orders_created"] += 1

            raw_wh = json.dumps(
                {
                    "id": f"evt_sim_{oid}",
                    "type": "payment.succeeded",
                    "data": {"order_id": oid, "amount": order_total},
                }
            ).encode("utf-8")
            try:
                wh = await timed_request(
                    client,
                    "POST",
                    "/api/payments/webhook",
                    latencies_ms,
                    stats,
                    content=raw_wh,
                    headers={
                        "X-Signature": sign_webhook(raw_wh, webhook_secret),
                        "Content-Type": "application/json",
                    },
                )
                if wh.status_code != 200:
                    stats["webhook_failures"] += 1
                    return

                acc = await timed_request(
                    client,
                    "POST",
                    f"/api/orders/{oid}/status",
                    latencies_ms,
                    stats,
                    headers=r_headers,
                    json={"status": "ACCEPTED"},
                )
                if acc.status_code != 200:
                    stats["accept_failures"] += 1
                    return

                ready = await timed_request(
                    client,
                    "POST",
                    f"/api/orders/{oid}/status",
                    latencies_ms,
                    stats,
                    headers=r_headers,
                    json={"status": "READY"},
                )
                if ready.status_code == 200:
                    stats["orders_ready"] += 1
                else:
                    stats["ready_failures"] += 1
            except httpx.TransportError:
                stats["transport_errors"] += 1

    tasks = []
    for i in range(total_orders):
        tasks.append(asyncio.create_task(place_and_ready(i)))
        await asyncio.sleep(interval)
    await asyncio.gather(*tasks)


async def sse_watcher_task(
    base_url: str,
    created_orders: dict[str, str],
    stop_event: asyncio.Event,
    stats: Counter,
) -> None:
    """Hold an open SSE stream on a created order until stop_event or terminal state."""
    while not created_orders and not stop_event.is_set():
        await asyncio.sleep(0.2)
    if not created_orders:
        return

    oid, cust_token = random.choice(list(created_orders.items()))
    try:
        async with httpx.AsyncClient(base_url=base_url, trust_env=False, timeout=None) as sc:
            async with sc.stream("GET", f"/api/orders/{oid}/track?token={cust_token}") as stream:
                if stream.status_code >= 500:
                    stats["http_500s"] += 1
                    return
                if stream.status_code == 200:
                    stats["sse_streams_opened"] += 1
                    async for line in stream.aiter_lines():
                        if line.startswith("data: "):
                            stats["sse_frames_received"] += 1
                        if stop_event.is_set():
                            break
    except Exception:
        stats["sse_errors"] += 1


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 1)


async def run_simulation(
    base_url: str,
    num_riders: int,
    num_orders: int,
    duration_seconds: float,
    webhook_secret: str,
    offer_timeout_seconds: float,
    sse_streams: int,
) -> None:
    limits = httpx.Limits(
        max_connections=200,
        max_keepalive_connections=30,
        keepalive_expiry=2.0,
    )
    async with httpx.AsyncClient(
        base_url=base_url, timeout=30.0, limits=limits, trust_env=False
    ) as client:
        health = await client.get("/health")
        assert health.status_code == 200, f"Server health check failed: {health.text}"

        print(f"Seeding {num_riders} riders, 5 restaurants, 40 customers...")
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": 5,
                "customers": 40,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
        assert seed_resp.status_code == 200, f"Seed failed: {seed_resp.text}"
        actors = seed_resp.json()

        stats: Counter = Counter()
        latencies_ms: list[float] = []
        created_orders: dict[str, str] = {}
        accepted_by_order: dict[str, list[str]] = {}
        accept_lock = asyncio.Lock()

        start_ts = time.monotonic()
        stop_at = start_ts + duration_seconds
        producer_done = asyncio.Event()
        sse_stop = asyncio.Event()

        # Assign ~10% riders to ignore offers and ~10% to accept late
        rider_tasks = []
        for idx, r in enumerate(actors["riders"]):
            if idx % 10 == 0:
                mode = "ignore"
            elif idx % 10 == 1:
                mode = "late"
            else:
                mode = "normal"
            rider_tasks.append(
                asyncio.create_task(
                    rider_loop(
                        client,
                        r,
                        mode,
                        offer_timeout_seconds,
                        stop_at,
                        producer_done,
                        accepted_by_order,
                        accept_lock,
                        latencies_ms,
                        stats,
                    )
                )
            )

        sse_tasks = [
            asyncio.create_task(sse_watcher_task(base_url, created_orders, sse_stop, stats))
            for _ in range(sse_streams)
        ]

        await order_producer(
            client,
            actors,
            num_orders,
            duration_seconds,
            webhook_secret,
            created_orders,
            latencies_ms,
            stats,
        )
        producer_done.set()

        await asyncio.gather(*rider_tasks)
        sse_stop.set()
        if sse_tasks:
            await asyncio.wait_for(asyncio.gather(*sse_tasks, return_exceptions=True), timeout=10.0)

        # Audit every created order via API to verify zero double assignments
        double_assignments = [oid for oid, riders in accepted_by_order.items() if len(riders) > 1]

        assigned_count = 0
        for oid, cust_token in created_orders.items():
            res = await timed_request(
                client,
                "GET",
                f"/api/orders/{oid}",
                latencies_ms,
                stats,
                headers={"Authorization": f"Bearer {cust_token}"},
            )
            if res.status_code == 200 and res.json().get("assigned_rider_id"):
                assigned_count += 1

        latencies_ms.sort()
        elapsed = round(time.monotonic() - start_ts, 2)
        print("\n=== Tomato Live Simulation Summary ===")
        print(f"Elapsed seconds           : {elapsed}s")
        print(f"Riders spawned            : {num_riders} (10% ignore, 10% late, 80% normal)")
        print(f"Orders created            : {stats['orders_created']}/{num_orders}")
        print(f"Orders marked READY       : {stats['orders_ready']}")
        print(f"Offers accepted           : {stats['offers_accepted']}")
        print(f"Offers ignored (mode)     : {stats['offers_ignored']}")
        print(f"Offers held late          : {stats['offers_held_late']}")
        print(f"Late accepts rejected 409 : {stats['late_accept_rejected_409']}")
        print(f"409 race conflicts        : {stats['accept_conflicts_409']}")
        print(f"Orders picked up          : {stats['picked_up']}")
        print(f"Orders delivered          : {stats['delivered']}")
        print(f"Assigned (API audit)      : {assigned_count}")
        print(f"Double assignments        : {len(double_assignments)}")
        print(f"Over-capacity violations  : {stats['over_capacity_violations']}")
        print(f"HTTP 500s                 : {stats['http_500s']}")
        print(
            f"Transport/Create failures : transport={stats['transport_errors']}, "
            f"create={stats['order_create_failures']}, webhook={stats['webhook_failures']}"
        )
        print(
            f"Latency (ms)              : p50={_percentile(latencies_ms, 50)}, "
            f"p95={_percentile(latencies_ms, 95)}, max={_percentile(latencies_ms, 100)}"
        )
        if sse_streams > 0:
            print(
                f"SSE streams opened        : {stats['sse_streams_opened']}/{sse_streams} "
                f"(frames={stats['sse_frames_received']})"
            )

        assert stats["orders_created"] == num_orders
        assert len(double_assignments) == 0, f"Double assignments detected: {double_assignments}"
        assert stats["over_capacity_violations"] == 0, "Rider capacity exceeded!"
        assert stats["http_500s"] == 0, f"HTTP 500 responses observed: {stats['http_500s']}"
        print("ASSERTION PASSED: 0 double assignments, 0 riders over capacity, 0 HTTP 500s.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load & concurrency simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000", help="Running Tomato Live API URL")
    parser.add_argument("--riders", type=int, default=100, help="Number of riders to spawn")
    parser.add_argument("--orders", type=int, default=300, help="Number of orders to dispatch (200-300)")
    parser.add_argument("--duration", type=float, default=120.0, help="Simulation window in seconds (default 120s)")
    parser.add_argument(
        "--offer-timeout",
        type=float,
        default=float(os.getenv("OFFER_TIMEOUT_SECONDS", "30")),
        help="Offer timeout seconds for late-accept simulation",
    )
    parser.add_argument(
        "--sse-streams",
        type=int,
        default=0,
        help="Optional number of concurrent SSE streams to hold open during simulation",
    )
    parser.add_argument(
        "--webhook-secret",
        default=os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
        help="Payment webhook HMAC secret",
    )
    args = parser.parse_args()
    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_riders=args.riders,
            num_orders=args.orders,
            duration_seconds=args.duration,
            webhook_secret=args.webhook_secret,
            offer_timeout_seconds=args.offer_timeout,
            sse_streams=args.sse_streams,
        )
    )


if __name__ == "__main__":
    main()
