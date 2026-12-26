"""Load and concurrency simulator for Tomato Live.

Spawns 100 riders and 200-300 orders over 2 minutes against a live Tomato Live
server (with configurable ignore/late rider ratios and optional concurrent SSE
streams), waits through a drain window until every order is assigned, reports
p50/p95 READY-to-assigned times, and asserts ZERO double assignments, ZERO
riders over capacity, ZERO HTTP 500s, and 100% order assignment.
"""

import argparse
import asyncio
from collections import Counter
from datetime import datetime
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
    elif resp.status_code == 429:
        stats["http_429s"] += 1
    elif resp.status_code >= 400 and resp.status_code != 409:
        stats["http_4xx_other"] += 1
    return resp


async def rider_loop(
    client: httpx.AsyncClient,
    rider: dict,
    mode: str,
    offer_timeout_seconds: float,
    ping_interval_seconds: float,
    total_orders: int,
    created_orders: dict[str, str],
    producer_done: asyncio.Event,
    drain_deadline_box: list[float | None],
    assigned_order_ids: set[str],
    accepted_by_order: dict[str, list[str]],
    ready_at_ts: dict[str, float],
    assigned_at_ts: dict[str, float],
    accept_lock: asyncio.Lock,
    latencies_ms: list[float],
    stats: Counter,
) -> None:
    lat = rider["lat"]
    lng = rider["lng"]
    headers = {"Authorization": f"Bearer {rider['token']}"}
    active_orders: list[dict] = []
    held_late_offers: list[tuple[dict, float]] = []
    last_ping_ts = 0.0

    while True:
        now = time.monotonic()
        all_assigned = producer_done.is_set() and len(assigned_order_ids) >= total_orders
        drain_expired = (
            drain_deadline_box[0] is not None and now >= drain_deadline_box[0]
        )

        # Keep running until all orders are assigned + delivered (or drain deadline expires)
        if all_assigned and not active_orders and not held_late_offers:
            break
        if drain_expired and not active_orders:
            break

        try:
            # 1. Heartbeat / location ping at configured cadence (default 5s, inside 60s TTL)
            if now - last_ping_ts >= ping_interval_seconds:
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
                    last_ping_ts = now

            # 2. Attempt any late-held offers strictly after server expires_at + clock skew margin
            still_waiting: list[tuple[dict, float]] = []
            now_wall = time.time()
            for held_offer, fire_wall_ts in held_late_offers:
                if now_wall >= fire_wall_ts:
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
                        stats["late_accept_unexpected_200"] += 1
                        if late_resp.json().get("active_orders", 0) > rider["capacity"]:
                            stats["over_capacity_violations"] += 1
                        oid = held_offer["order_id"]
                        async with accept_lock:
                            accepted_by_order.setdefault(oid, []).append(rider["id"])
                            if oid in created_orders:
                                assigned_order_ids.add(oid)
                                assigned_at_ts.setdefault(oid, time.monotonic())
                        active_orders.append({"id": oid, "step": "ASSIGNED", "ticks": 0})
                elif not all_assigned and not drain_expired:
                    still_waiting.append((held_offer, fire_wall_ts))
            held_late_offers = still_waiting

            # 3. Poll and handle offers while unassigned orders remain
            if not all_assigned and not drain_expired:
                if mode != "ignore":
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
                            if offer["order_id"] not in created_orders:
                                stats["foreign_offers_skipped"] += 1
                                continue
                            if mode == "late" and len(held_late_offers) < 2:
                                already = any(
                                    o["offer_id"] == offer["offer_id"]
                                    for o, _ in held_late_offers
                                )
                                if not already:
                                    try:
                                        exp_wall = datetime.fromisoformat(offer["expires_at"]).timestamp()
                                    except (KeyError, ValueError):
                                        exp_wall = time.time() + offer_timeout_seconds
                                    held_late_offers.append(
                                        (offer, max(time.time(), exp_wall) + 3.0)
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
                                    if oid in created_orders:
                                        assigned_order_ids.add(oid)
                                        assigned_at_ts.setdefault(oid, time.monotonic())
                                active_orders.append({"id": oid, "step": "ASSIGNED", "ticks": 0})
                            elif acc.status_code == 409:
                                stats["accept_conflicts_409"] += 1
                else:
                    poll = await timed_request(
                        client,
                        "GET",
                        f"/api/riders/{rider['id']}/offers",
                        latencies_ms,
                        stats,
                        headers=headers,
                    )
                    if poll.status_code == 200 and poll.json().get("offers"):
                        own_ignored = [
                            o for o in poll.json()["offers"] if o["order_id"] in created_orders
                        ]
                        stats["offers_ignored"] += len(own_ignored)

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

        await asyncio.sleep(random.uniform(0.35, 0.7))


async def order_producer(
    client: httpx.AsyncClient,
    actors: dict,
    total_orders: int,
    duration_seconds: float,
    webhook_secret: str,
    created_orders: dict[str, str],
    ready_at_ts: dict[str, float],
    latencies_ms: list[float],
    stats: Counter,
) -> tuple[float, float, float]:
    customers = actors["customers"]
    restaurants = actors["restaurants"]
    interval = duration_seconds / max(total_orders, 1)
    create_ts_box: list[float] = []
    ready_ts_box: list[float] = []

    async def place_and_ready(idx: int) -> None:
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
        create_ts_box.append(time.monotonic())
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
                now_ready = time.monotonic()
                ready_at_ts[oid] = now_ready
                ready_ts_box.append(now_ready)
                stats["orders_ready"] += 1
            else:
                stats["ready_failures"] += 1
        except httpx.TransportError:
            stats["transport_errors"] += 1

    schedule_start = time.monotonic()
    tasks = []
    for i in range(total_orders):
        target_ts = schedule_start + (i * interval)
        delay = target_ts - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        tasks.append(asyncio.create_task(place_and_ready(i)))
    arrival_elapsed = round(time.monotonic() - schedule_start, 2)
    await asyncio.gather(*tasks)
    create_window = round((max(create_ts_box) - schedule_start) if create_ts_box else 0.0, 2)
    ready_window = round((max(ready_ts_box) - schedule_start) if ready_ts_box else 0.0, 2)
    return arrival_elapsed, create_window, ready_window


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
        sse_timeout = httpx.Timeout(connect=10.0, read=25.0, write=10.0, pool=10.0)
        async with httpx.AsyncClient(base_url=base_url, trust_env=False, timeout=sse_timeout) as sc:
            async with sc.stream("GET", f"/api/orders/{oid}/track?token={cust_token}") as stream:
                if stream.status_code >= 500:
                    stats["http_500s"] += 1
                    return
                if stream.status_code == 200:
                    stats["sse_streams_opened"] += 1
                    async for line in stream.aiter_lines():
                        if line.startswith("data: "):
                            stats["sse_frames_received"] += 1
                            try:
                                ev = json.loads(line[6:])
                                ev_type = ev.get("event", "")
                                if ev_type == "location_update":
                                    stats["sse_location_events"] += 1
                                elif ev_type in ("status_update", "rider_assigned"):
                                    stats["sse_status_events"] += 1
                            except json.JSONDecodeError:
                                pass
                        if stop_event.is_set():
                            break
    except Exception:
        stats["sse_errors"] += 1


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 2)


async def run_simulation(
    base_url: str,
    num_riders: int,
    num_orders: int,
    duration_seconds: float,
    webhook_secret: str,
    offer_timeout_seconds: float,
    ping_interval_seconds: float,
    sse_streams: int,
    ignore_pct: float,
    late_pct: float,
    drain_seconds: float,
    overall_deadline: float,
    near_lat: float,
    near_lng: float,
) -> None:
    limits = httpx.Limits(
        max_connections=350,
        max_keepalive_connections=60,
        keepalive_expiry=5.0,
    )
    async with httpx.AsyncClient(
        base_url=base_url, timeout=60.0, limits=limits, trust_env=False
    ) as client:
        health = await client.get("/health")
        assert health.status_code == 200, f"Server health check failed: {health.text}"

        ignore_count = int(round(num_riders * ignore_pct))
        late_count = int(round(num_riders * late_pct))
        normal_count = max(0, num_riders - ignore_count - late_count)
        print(
            f"Seeding {num_riders} riders ({normal_count} normal, {ignore_count} ignore, "
            f"{late_count} late), 5 restaurants, 40 customers..."
        )
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": 5,
                "customers": 40,
                "near": {"lat": near_lat, "lng": near_lng},
                "rider_capacity": 2,
            },
        )
        assert seed_resp.status_code == 200, f"Seed failed: {seed_resp.text}"
        actors = seed_resp.json()

        stats: Counter = Counter()
        latencies_ms: list[float] = []
        created_orders: dict[str, str] = {}
        assigned_order_ids: set[str] = set()
        accepted_by_order: dict[str, list[str]] = {}
        ready_at_ts: dict[str, float] = {}
        assigned_at_ts: dict[str, float] = {}
        accept_lock = asyncio.Lock()

        start_ts = time.monotonic()
        producer_done = asyncio.Event()
        drain_deadline_box: list[float | None] = [None]
        sse_stop = asyncio.Event()

        modes: list[str] = (
            ["ignore"] * ignore_count + ["late"] * late_count + ["normal"] * normal_count
        )
        while len(modes) < num_riders:
            modes.append("normal")

        rider_tasks = [
            asyncio.create_task(
                rider_loop(
                    client,
                    r,
                    modes[idx],
                    offer_timeout_seconds,
                    ping_interval_seconds,
                    num_orders,
                    created_orders,
                    producer_done,
                    drain_deadline_box,
                    assigned_order_ids,
                    accepted_by_order,
                    ready_at_ts,
                    assigned_at_ts,
                    accept_lock,
                    latencies_ms,
                    stats,
                )
            )
            for idx, r in enumerate(actors["riders"])
        ]

        sse_tasks = [
            asyncio.create_task(sse_watcher_task(base_url, created_orders, sse_stop, stats))
            for _ in range(sse_streams)
        ]

        workload_start_ts = time.monotonic()
        hard_deadline_ts = start_ts + overall_deadline
        try:
            arrival_elapsed, create_window, ready_window = await order_producer(
                client,
                actors,
                num_orders,
                duration_seconds,
                webhook_secret,
                created_orders,
                ready_at_ts,
                latencies_ms,
                stats,
            )
            producer_done.set()
            workload_elapsed = round(time.monotonic() - workload_start_ts, 2)
            arrival_rate = round(num_orders / max(arrival_elapsed, 0.01), 2)
            drain_start_ts = time.monotonic()
            drain_cap = max(
                start_ts + duration_seconds,
                time.monotonic() + max(drain_seconds, 2.5 * offer_timeout_seconds),
            )
            drain_deadline_box[0] = min(drain_cap, hard_deadline_ts - 20.0)

            remaining_for_riders = max(5.0, (hard_deadline_ts - 15.0) - time.monotonic())
            try:
                await asyncio.wait_for(asyncio.gather(*rider_tasks), timeout=remaining_for_riders)
            except asyncio.TimeoutError:
                stats["overall_deadline_hit"] = 1
                for t in rider_tasks:
                    t.cancel()
                await asyncio.gather(*rider_tasks, return_exceptions=True)
            drain_elapsed = round(time.monotonic() - drain_start_ts, 2)
        finally:
            sse_stop.set()
            if sse_tasks:
                _, pending_sse = await asyncio.wait(sse_tasks, timeout=10.0)
                for pt in pending_sse:
                    pt.cancel()
                if pending_sse:
                    await asyncio.gather(*pending_sse, return_exceptions=True)

        # Bounded concurrent API audit across all created orders
        audit_start_ts = time.monotonic()
        double_assignments = [oid for oid, riders in accepted_by_order.items() if len(riders) > 1]

        assigned_count = 0
        delivered_audit = 0
        audit_sem = asyncio.Semaphore(20)

        async def audit_one(oid: str, cust_token: str) -> tuple[bool, bool]:
            async with audit_sem:
                res = await timed_request(
                    client,
                    "GET",
                    f"/api/orders/{oid}",
                    latencies_ms,
                    stats,
                    headers={"Authorization": f"Bearer {cust_token}"},
                )
                if res.status_code == 200:
                    data = res.json()
                    return bool(data.get("assigned_rider_id")), data.get("status") == "DELIVERED"
                return False, False

        audit_results = await asyncio.gather(
            *(audit_one(oid, tok) for oid, tok in created_orders.items())
        )
        for is_assg, is_deliv in audit_results:
            if is_assg:
                assigned_count += 1
            if is_deliv:
                delivered_audit += 1

        post_health = await client.get("/health")
        post_sse_clients = None
        if post_health.status_code == 200:
            th = (post_health.json().get("workers") or {}).get("tracking_hub") or {}
            post_sse_clients = th.get("total_clients")

        audit_elapsed = round(time.monotonic() - audit_start_ts, 2)
        ready_to_assigned_s = sorted(
            max(0.0, assigned_at_ts[oid] - ready_at_ts[oid])
            for oid in assigned_at_ts
            if oid in ready_at_ts
        )
        latencies_ms.sort()
        elapsed = round(time.monotonic() - start_ts, 2)
        throughput = round(stats["orders_ready"] / max(workload_elapsed, 0.01), 2)
        remaining_unassigned = num_orders - assigned_count

        print("\n=== Tomato Live Simulation Summary ===")
        print(f"Geo isolation cell        : ({near_lat}, {near_lng}), foreign_offers_skipped={stats['foreign_offers_skipped']}")
        print(f"Scheduled arrival window  : {duration_seconds}s @ {round(num_orders / max(duration_seconds, 0.01), 2)}/s")
        print(f"Actual arrival elapsed    : {arrival_elapsed}s @ {arrival_rate}/s")
        print(f"Order creation window     : {create_window}s ({stats['orders_created']}/{num_orders} created)")
        print(f"Order READY window        : {ready_window}s ({stats['orders_ready']}/{num_orders} READY)")
        print(f"Drain / Audit / Total     : drain={drain_elapsed}s, audit={audit_elapsed}s, total={elapsed}s (deadline={overall_deadline}s)")
        print(f"Throughput (READY)        : {throughput} orders/s")
        print(f"Riders spawned            : {num_riders} (normal={normal_count}, ignore={ignore_count}, late={late_count})")
        print(f"Location pings sent       : {stats['location_pings']} (interval={ping_interval_seconds}s)")
        print(f"Assignment & delivery     : assigned={assigned_count}/{num_orders}, delivered={delivered_audit}/{num_orders}, remaining_unassigned={remaining_unassigned}")
        print(f"Offers accepted / ignored : accepted={stats['offers_accepted']}, ignored={stats['offers_ignored']}")
        print(f"Expired offer attempts    : held={stats['offers_held_late']}, rejected_409={stats['late_accept_rejected_409']}, unexpected_200={stats['late_accept_unexpected_200']}")
        print(f"409 race conflicts        : {stats['accept_conflicts_409']}")
        print(f"Double assignments        : {len(double_assignments)}")
        print(f"Over-capacity violations  : {stats['over_capacity_violations']}")
        print(
            f"HTTP errors               : 500s={stats['http_500s']}, 429s={stats['http_429s']}, "
            f"4xx_other={stats['http_4xx_other']}, create_fail={stats['order_create_failures']}, "
            f"wh_fail={stats['webhook_failures']}, acc_fail={stats['accept_failures']}, "
            f"ready_fail={stats['ready_failures']}, transport={stats['transport_errors']}"
        )
        print(
            f"READY->assigned (s)       : p50={_percentile(ready_to_assigned_s, 50)}, "
            f"p95={_percentile(ready_to_assigned_s, 95)}, max={_percentile(ready_to_assigned_s, 100)}"
        )
        print(
            f"HTTP Latency (ms)         : p50={_percentile(latencies_ms, 50)}, "
            f"p95={_percentile(latencies_ms, 95)}, max={_percentile(latencies_ms, 100)}"
        )
        if sse_streams > 0:
            print(
                f"SSE delivery & cleanup    : opened={stats['sse_streams_opened']}/{sse_streams}, "
                f"frames={stats['sse_frames_received']} (status={stats['sse_status_events']}, loc={stats['sse_location_events']}), "
                f"errors={stats['sse_errors']}, post_cleanup_clients={post_sse_clients}"
            )

        assert stats["orders_created"] == num_orders, f"Only created {stats['orders_created']}/{num_orders}"
        assert stats["orders_ready"] == num_orders, f"Only marked READY {stats['orders_ready']}/{num_orders}"
        assert assigned_count == num_orders, f"Only {assigned_count}/{num_orders} orders assigned!"
        assert len(double_assignments) == 0, f"Double assignments detected: {double_assignments}"
        assert stats["over_capacity_violations"] == 0, "Rider capacity exceeded!"
        assert stats["http_500s"] == 0, f"HTTP 500 responses observed: {stats['http_500s']}"
        assert stats["late_accept_unexpected_200"] == 0, (
            f"Expired offers unexpectedly accepted: {stats['late_accept_unexpected_200']}"
        )
        if sse_streams > 0:
            assert stats["sse_streams_opened"] == sse_streams, (
                f"Expected {sse_streams} SSE streams, got {stats['sse_streams_opened']}"
            )
            assert stats["sse_frames_received"] >= sse_streams, "Missing initial SSE snapshot frames"
        print("ASSERTION PASSED: 100% created/ready/assigned, 0 double assignments, 0 over capacity, 0 expired accepts, 0 HTTP 500s.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load & concurrency simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000", help="Running Tomato Live API URL")
    parser.add_argument("--riders", type=int, default=100, help="Number of riders to spawn")
    parser.add_argument("--orders", type=int, default=300, help="Number of orders to dispatch (200-300)")
    parser.add_argument("--duration", type=float, default=120.0, help="Target simulation window in seconds")
    parser.add_argument("--drain-seconds", type=float, default=90.0, help="Minimum post-producer drain window in seconds")
    parser.add_argument("--overall-deadline", type=float, default=660.0, help="Hard upper bound for total simulation runtime in seconds")
    parser.add_argument("--ignore-pct", type=float, default=0.10, help="Fraction of riders that ignore offers (0.0-1.0)")
    parser.add_argument("--late-pct", type=float, default=0.10, help="Fraction of riders that accept offers late (0.0-1.0)")
    parser.add_argument(
        "--offer-timeout",
        type=float,
        default=float(os.getenv("OFFER_TIMEOUT_SECONDS", "30")),
        help="Offer timeout seconds for late-accept simulation",
    )
    parser.add_argument(
        "--ping-interval",
        type=float,
        default=5.0,
        help="Rider location ping interval in seconds (default 5.0)",
    )
    parser.add_argument(
        "--sse-streams",
        type=int,
        default=0,
        help="Optional number of concurrent SSE streams to hold open during simulation",
    )
    parser.add_argument(
        "--near-lat",
        type=float,
        default=12.9716,
        help="Seed latitude for test actors (default 12.9716)",
    )
    parser.add_argument(
        "--near-lng",
        type=float,
        default=77.5946,
        help="Seed longitude for test actors (default 77.5946)",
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
            ping_interval_seconds=args.ping_interval,
            sse_streams=args.sse_streams,
            ignore_pct=args.ignore_pct,
            late_pct=args.late_pct,
            drain_seconds=args.drain_seconds,
            overall_deadline=args.overall_deadline,
            near_lat=args.near_lat,
            near_lng=args.near_lng,
        )
    )


if __name__ == "__main__":
    main()
