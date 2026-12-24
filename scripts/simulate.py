"""Load and concurrency simulator for Tomato Live.

Spawns 100 riders and 200-300 orders over 2 minutes against a live Tomato Live
server and asserts ZERO double assignments.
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


async def rider_loop(
    client: httpx.AsyncClient,
    rider: dict,
    stop_at: float,
    producer_done: asyncio.Event,
    accepted_by_order: dict[str, list[str]],
    accept_lock: asyncio.Lock,
    stats: Counter,
) -> None:
    lat = rider["lat"]
    lng = rider["lng"]
    headers = {"Authorization": f"Bearer {rider['token']}"}
    active_orders: list[dict] = []
    drain_until: float | None = None

    while True:
        now = time.monotonic()
        if producer_done.is_set() and drain_until is None:
            drain_until = max(stop_at, now + 15.0)
        can_poll = (not producer_done.is_set()) or (drain_until is not None and now < drain_until)
        hard_stop = drain_until is not None and now >= drain_until + 15.0
        if hard_stop or (not can_poll and not active_orders):
            break

        try:
            # 1. Heartbeat / location ping
            lat += random.uniform(-0.0004, 0.0004)
            lng += random.uniform(-0.0004, 0.0004)
            ping = await client.post(
                f"/api/riders/{rider['id']}/location",
                headers=headers,
                json={"lat": round(lat, 6), "lng": round(lng, 6)},
            )
            if ping.status_code == 200:
                stats["location_pings"] += 1

            # 2. Poll and accept offers while simulation or drain window is active
            if can_poll:
                poll = await client.get(f"/api/riders/{rider['id']}/offers", headers=headers)
                if poll.status_code == 200:
                    for offer in poll.json().get("offers", []):
                        acc = await client.post(
                            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                            headers=headers,
                        )
                        if acc.status_code == 200:
                            stats["offers_accepted"] += 1
                            oid = offer["order_id"]
                            async with accept_lock:
                                accepted_by_order.setdefault(oid, []).append(rider["id"])
                            active_orders.append({"id": oid, "step": "ASSIGNED", "ticks": 0})
                        elif acc.status_code == 409:
                            stats["accept_conflicts_409"] += 1

            # 3. Advance assigned orders through PICKED_UP -> DELIVERED
            remaining = []
            for item in active_orders:
                item["ticks"] += 1
                item["retries"] = item.get("retries", 0)
                if item["step"] == "ASSIGNED" and item["ticks"] >= 1:
                    pu = await client.post(
                        f"/api/orders/{item['id']}/status",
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
                    dl = await client.post(
                        f"/api/orders/{item['id']}/status",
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

            try:
                resp = await client.post(
                    "/api/orders",
                    headers=c_headers,
                    json={
                        "restaurant_id": rest["id"],
                        "total": round(random.uniform(149.0, 899.0), 2),
                        "delivery_lat": round(rest["lat"] + random.uniform(-0.015, 0.015), 6),
                        "delivery_lng": round(rest["lng"] + random.uniform(-0.015, 0.015), 6),
                    },
                )
            except httpx.TransportError:
                resp = await client.post(
                    "/api/orders",
                    headers=c_headers,
                    json={
                        "restaurant_id": rest["id"],
                        "total": round(random.uniform(149.0, 899.0), 2),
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
                    "data": {"order_id": oid},
                }
            ).encode("utf-8")
            try:
                wh = await client.post(
                    "/api/payments/webhook",
                    content=raw_wh,
                    headers={
                        "X-Signature": sign_webhook(raw_wh, webhook_secret),
                        "Content-Type": "application/json",
                    },
                )
                if wh.status_code != 200:
                    stats["webhook_failures"] += 1
                    return

                acc = await client.post(
                    f"/api/orders/{oid}/status",
                    headers=r_headers,
                    json={"status": "ACCEPTED"},
                )
                if acc.status_code != 200:
                    stats["accept_failures"] += 1
                    return

                ready = await client.post(
                    f"/api/orders/{oid}/status",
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


async def run_simulation(
    base_url: str,
    num_riders: int,
    num_orders: int,
    duration_seconds: float,
    webhook_secret: str,
) -> None:
    limits = httpx.Limits(
        max_connections=150,
        max_keepalive_connections=20,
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
        created_orders: dict[str, str] = {}
        accepted_by_order: dict[str, list[str]] = {}
        accept_lock = asyncio.Lock()

        start_ts = time.monotonic()
        stop_at = start_ts + duration_seconds
        producer_done = asyncio.Event()

        rider_tasks = [
            asyncio.create_task(
                rider_loop(
                    client, r, stop_at, producer_done, accepted_by_order, accept_lock, stats
                )
            )
            for r in actors["riders"]
        ]

        await order_producer(
            client,
            actors,
            num_orders,
            duration_seconds,
            webhook_secret,
            created_orders,
            stats,
        )
        producer_done.set()

        # Let riders finish draining remaining assigned orders until stop_at + drain window
        await asyncio.gather(*rider_tasks)

        # Audit every created order via API to verify zero double assignments
        double_assignments = [oid for oid, riders in accepted_by_order.items() if len(riders) > 1]
        assert not double_assignments, f"Double assignments detected: {double_assignments}"

        assigned_count = 0
        for oid, cust_token in created_orders.items():
            res = await client.get(
                f"/api/orders/{oid}",
                headers={"Authorization": f"Bearer {cust_token}"},
            )
            if res.status_code == 200 and res.json().get("assigned_rider_id"):
                assigned_count += 1

        elapsed = round(time.monotonic() - start_ts, 2)
        print("\n=== Tomato Live Simulation Summary ===")
        print(f"Elapsed seconds      : {elapsed}s")
        print(f"Riders spawned       : {num_riders}")
        print(f"Orders created       : {stats['orders_created']}/{num_orders}")
        print(f"Orders marked READY  : {stats['orders_ready']}")
        print(f"Offers accepted      : {stats['offers_accepted']}")
        print(f"409 race conflicts   : {stats['accept_conflicts_409']}")
        print(f"Orders picked up     : {stats['picked_up']}")
        print(f"Orders delivered     : {stats['delivered']}")
        print(f"Assigned (API audit) : {assigned_count}")
        print(f"Double assignments   : {len(double_assignments)}")

        assert stats["orders_created"] == num_orders
        assert len(double_assignments) == 0, "Double assignment assertion failed!"
        print("ASSERTION PASSED: ZERO double assignments across all orders.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load & concurrency simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000", help="Running Tomato Live API URL")
    parser.add_argument("--riders", type=int, default=100, help="Number of riders to spawn")
    parser.add_argument("--orders", type=int, default=240, help="Number of orders to dispatch (200-300)")
    parser.add_argument("--duration", type=float, default=120.0, help="Simulation window in seconds (default 120s)")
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
        )
    )


if __name__ == "__main__":
    main()
