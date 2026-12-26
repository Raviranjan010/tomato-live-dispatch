import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
import time
import uuid

import redis.asyncio as aioredis
from sqlalchemy import func, select, update

from app.config import get_settings
from app.database import get_session_factory
from app.models import DispatchOffer, OfferStatus, Order, OrderEvent, OrderStatus, Restaurant, Rider
from app.redis_client import close_blocking_redis, get_blocking_redis, get_redis
from app.services.geo import haversine_km
from app.services.state_machine import (
    DISPATCH_INFLIGHT_ZSET,
    DISPATCH_QUEUE_KEY,
    DISPATCH_QUEUED_SET,
    DISPATCH_RETRY_ZSET,
    enqueue_dispatch_orders,
    get_cached_restaurant,
)

logger = logging.getLogger(__name__)


class DispatchManager:
    """Runs concurrent Redis dispatch workers and the expired-offer reaper inside FastAPI lifespan."""

    def __init__(self) -> None:
        self._stop_event = asyncio.Event()
        self._retry_wakeup = asyncio.Event()
        self._next_retry_delay_s: float = 60.0
        self._inflight_tasks: set[asyncio.Task] = set()
        self._worker_tasks: list[asyncio.Task] = []
        self._reaper_task: asyncio.Task | None = None
        self._retry_task: asyncio.Task | None = None

        self._started_at: datetime | None = None
        self._worker_last_tick_at: datetime | None = None
        self._reaper_last_tick_at: datetime | None = None
        self._retry_last_tick_at: datetime | None = None
        self._jobs_processed: int = 0
        self._offers_created: int = 0
        self._offers_expired: int = 0
        self._retries_flushed: int = 0
        self._worker_errors: int = 0
        self._last_error: str | None = None
        self._ready_backlog: int = 0
        self._backlog_checked_at: float = 0.0
        self._last_escalation_sweep_mono: float = 0.0
        self._escalated_events: int = 0

    def health_snapshot(self) -> dict:
        """Return health status and runtime counters for dispatch, reaper, and retry tasks."""
        return {
            "started_at": self._started_at.isoformat() if self._started_at else None,
            "dispatch_worker_running": any(not t.done() for t in self._worker_tasks),
            "reaper_running": self._reaper_task is not None and not self._reaper_task.done(),
            "retry_flusher_running": self._retry_task is not None and not self._retry_task.done(),
            "inflight_tasks": len(self._inflight_tasks),
            "worker_last_tick_at": self._worker_last_tick_at.isoformat() if self._worker_last_tick_at else None,
            "reaper_last_tick_at": self._reaper_last_tick_at.isoformat() if self._reaper_last_tick_at else None,
            "retry_last_tick_at": self._retry_last_tick_at.isoformat() if self._retry_last_tick_at else None,
            "jobs_processed": self._jobs_processed,
            "offers_created": self._offers_created,
            "offers_expired": self._offers_expired,
            "retries_flushed": self._retries_flushed,
            "escalated_events": self._escalated_events,
            "worker_errors": self._worker_errors,
            "last_error": self._last_error,
        }

    async def _recover_pending_work_on_start(self) -> None:
        """Non-destructively sync queued set and recover any interrupted in-flight jobs on boot."""
        try:
            redis = get_redis()
            # 1. Re-enqueue any interrupted jobs left in dispatch:inflight by a previous crashed worker
            inflight_ids = await redis.zrange(DISPATCH_INFLIGHT_ZSET, 0, -1)
            if inflight_ids:
                await redis.zrem(DISPATCH_INFLIGHT_ZSET, *inflight_ids)
                await enqueue_dispatch_orders(redis, inflight_ids, prioritize=True)
                logger.info("Recovered %d interrupted inflight dispatch jobs on startup", len(inflight_ids))

            # 2. Ensure DISPATCH_QUEUED_SET reflects existing items without deleting queue or retries
            existing_queue = await redis.lrange(DISPATCH_QUEUE_KEY, 0, -1)
            if existing_queue:
                valid_ids = []
                for raw_id in existing_queue:
                    try:
                        valid_ids.append(str(uuid.UUID(str(raw_id))))
                    except ValueError:
                        continue
                if valid_ids:
                    await redis.sadd(DISPATCH_QUEUED_SET, *valid_ids)

            # 3. Rebuild riders:geo & live TTLs from PostgreSQL when Redis was wiped/restarted empty
            if await redis.zcard("riders:geo") == 0:
                await self._rehydrate_online_riders_in_redis(redis)
        except Exception as exc:
            self._last_error = str(exc)
            logger.warning("Startup pending dispatch recovery skipped: %s", exc)

    async def _rehydrate_online_riders_in_redis(self, redis) -> int:
        """Restore active online riders (with remaining 60s TTL) from PostgreSQL into empty Redis GEO."""
        settings = get_settings()
        factory = get_session_factory()
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(seconds=settings.RIDER_OFFLINE_SECONDS)
        async with factory() as db:
            rows = (
                await db.execute(
                    select(Rider).where(
                        Rider.is_online.is_(True),
                        Rider.last_ping_at.is_not(None),
                        Rider.last_ping_at > cutoff,
                        Rider.lat.is_not(None),
                        Rider.lng.is_not(None),
                    )
                )
            ).scalars().all()
        if not rows:
            return 0
        geo_entries: list[float | str] = []
        ttl_items: list[tuple[str, int]] = []
        for r in rows:
            rem_ttl = int(settings.RIDER_OFFLINE_SECONDS - (now - r.last_ping_at).total_seconds())
            if rem_ttl <= 1:
                continue
            geo_entries.extend([float(r.lng), float(r.lat), str(r.id)])
            ttl_items.append((str(r.id), rem_ttl))
        if not geo_entries:
            return 0
        await redis.geoadd("riders:geo", geo_entries)
        pipe = redis.pipeline()
        for rid_str, rem_ttl in ttl_items:
            pipe.set(f"rider:alive:{rid_str}", "1", ex=rem_ttl)
        await pipe.execute()
        logger.info("Rehydrated %d online riders into Redis GEO after empty store", len(ttl_items))
        return len(ttl_items)

    async def start(self) -> None:
        """Start background worker dispatcher, retry flusher, and reaper asyncio tasks."""
        settings = get_settings()
        self._stop_event.clear()
        self._retry_wakeup.clear()
        self._next_retry_delay_s = 60.0
        self._started_at = datetime.now(timezone.utc)
        await self._recover_pending_work_on_start()
        worker_count = max(1, settings.DISPATCH_WORKERS)
        self._worker_tasks = [
            asyncio.create_task(self._worker_loop(worker_count), name="dispatch-worker")
        ]
        self._reaper_task = asyncio.create_task(self._reaper_loop(), name="offer-reaper")
        self._retry_task = asyncio.create_task(self._retry_loop(), name="dispatch-retry-flusher")
        logger.info("DispatchManager started %d-slot worker, retry flusher, and reaper", worker_count)

    async def stop(self) -> None:
        """Gracefully stop background tasks on application shutdown."""
        self._stop_event.set()
        self._retry_wakeup.set()
        tasks = [*self._worker_tasks, *list(self._inflight_tasks)]
        if self._reaper_task is not None:
            tasks.append(self._reaper_task)
        if self._retry_task is not None:
            tasks.append(self._retry_task)
        for task in tasks:
            if not task.done():
                task.cancel()
        await close_blocking_redis()
        for task in tasks:
            if not task.done():
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._worker_tasks.clear()
        self._inflight_tasks.clear()
        logger.info("DispatchManager stopped cleanly")

    async def _run_dispatch_task(self, raw_order_id: str, sem: asyncio.Semaphore) -> None:
        redis = get_redis()
        completed = False
        try:
            await self.dispatch_order(raw_order_id)
            completed = True
            self._jobs_processed += 1
        except asyncio.CancelledError:
            try:
                await enqueue_dispatch_orders(redis, [raw_order_id], prioritize=True)
            except Exception:
                pass
            raise
        except Exception as exc:
            self._worker_errors += 1
            self._last_error = str(exc)
            logger.exception("Error dispatching order %s: %s", raw_order_id, exc)
        finally:
            try:
                await redis.zrem(DISPATCH_INFLIGHT_ZSET, raw_order_id)
                if not completed and not self._stop_event.is_set():
                    await enqueue_dispatch_orders(redis, [raw_order_id], prioritize=False)
            except Exception:
                pass
            sem.release()

    async def _worker_loop(self, worker_count: int = 4) -> None:
        """Consume order IDs on a dedicated blocking Redis connection and fan out up to worker_count tasks."""
        sem = asyncio.Semaphore(worker_count)
        backoff_s = 0.5
        while not self._stop_event.is_set():
            await sem.acquire()
            if self._stop_event.is_set():
                sem.release()
                break
            try:
                blocking_redis = get_blocking_redis()
                item = await blocking_redis.blpop(DISPATCH_QUEUE_KEY, timeout=5)
                self._worker_last_tick_at = datetime.now(timezone.utc)
                backoff_s = 0.5
                if item is None:
                    sem.release()
                    continue
                _, raw_order_id = item
                regular_redis = get_redis()
                pipe = regular_redis.pipeline()
                pipe.zadd(DISPATCH_INFLIGHT_ZSET, {raw_order_id: time.time() + 20.0})
                pipe.srem(DISPATCH_QUEUED_SET, raw_order_id)
                await pipe.execute()
                task = asyncio.create_task(self._run_dispatch_task(raw_order_id, sem))
                self._inflight_tasks.add(task)
                task.add_done_callback(self._inflight_tasks.discard)
            except asyncio.CancelledError:
                sem.release()
                raise
            except (aioredis.TimeoutError, aioredis.ConnectionError, OSError) as exc:
                sem.release()
                self._worker_errors += 1
                self._last_error = str(exc)
                logger.warning("Dispatch worker Redis BLPOP reconnect (%s); retrying in %.1fs", exc, backoff_s)
                await asyncio.sleep(backoff_s)
                backoff_s = min(5.0, backoff_s * 1.5)
            except Exception as exc:
                sem.release()
                self._worker_errors += 1
                self._last_error = str(exc)
                logger.exception("Error in dispatch worker loop: %s", exc)
                await asyncio.sleep(1.0)

    async def _retry_loop(self) -> None:
        """Flush delayed retry orders; sleeps until next due retry or 60s when ZSET is empty."""
        while not self._stop_event.is_set():
            try:
                wait_timeout = await self._flush_due_retries()
                self._retry_last_tick_at = datetime.now(timezone.utc)
                self._next_retry_delay_s = wait_timeout
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._worker_errors += 1
                self._last_error = str(exc)
                logger.warning("Error in dispatch retry loop: %s", exc)
                wait_timeout = 5.0

            self._retry_wakeup.clear()
            if self._stop_event.is_set():
                break
            waiter = asyncio.create_task(self._retry_wakeup.wait())
            stopper = asyncio.create_task(self._stop_event.wait())
            try:
                done, pending = await asyncio.wait(
                    {waiter, stopper},
                    timeout=wait_timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
            except asyncio.CancelledError:
                waiter.cancel()
                stopper.cancel()
                raise

    @staticmethod
    def _retry_delay_for_order(order: Order, now: datetime, contended: bool = False) -> float:
        """Compute bounded exponential backoff (escalating to 300s slow-recovery past 30m; never silently dropped)."""
        if contended:
            return 0.5
        ref_time = order.ready_at or order.updated_at
        age_s = max(0.0, (now - ref_time).total_seconds())
        if age_s >= 1800:
            return 300.0
        if age_s < 20:
            return 1.5
        if age_s < 90:
            return 5.0
        if age_s < 300:
            return 15.0
        return 60.0

    async def _schedule_retry(
        self,
        db,
        redis,
        order: Order,
        now: datetime,
        contended: bool = False,
    ) -> None:
        delay_s = self._retry_delay_for_order(order, now, contended=contended)
        if not contended:
            ref_time = order.ready_at or order.updated_at
            if (now - ref_time).total_seconds() >= 1800:
                existing_esc = await db.execute(
                    select(OrderEvent.id).where(
                        OrderEvent.order_id == order.id,
                        OrderEvent.reason == "DISPATCH_ESCALATED_NO_RIDER",
                    ).limit(1)
                )
                if existing_esc.scalar_one_or_none() is None:
                    db.add(
                        OrderEvent(
                            order_id=order.id,
                            from_status=order.status.value,
                            to_status=order.status.value,
                            actor_id=None,
                            reason="DISPATCH_ESCALATED_NO_RIDER",
                        )
                    )
                    await db.commit()
                    self._escalated_events += 1
                    logger.warning(
                        "DISPATCH_ESCALATION: Order %s unassigned after 30m in READY; retaining 300s slow-recovery sweep",
                        order.id,
                    )
        await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + delay_s})
        self._retry_wakeup.set()

    async def _reaper_loop(self) -> None:
        """Expire timed-out PENDING offers and re-enqueue unassigned READY orders."""
        settings = get_settings()
        interval = max(0.5, settings.REAPER_INTERVAL_SECONDS)
        while not self._stop_event.is_set():
            try:
                await self.reap_expired_offers()
                self._reaper_last_tick_at = datetime.now(timezone.utc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._worker_errors += 1
                self._last_error = str(exc)
                logger.warning("Error in offer reaper loop: %s", exc)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue

    async def _flush_due_retries(self) -> float:
        """Move due retry orders into dispatch:queue and return seconds until next retry."""
        redis = get_redis()
        now_ts = time.time()
        due_ids = await redis.zrangebyscore(DISPATCH_RETRY_ZSET, min=0, max=now_ts, start=0, num=200)
        if due_ids:
            await redis.zrem(DISPATCH_RETRY_ZSET, *due_ids)
            flushed = await enqueue_dispatch_orders(redis, due_ids, prioritize=False)
            self._retries_flushed += flushed
        next_entry = await redis.zrange(DISPATCH_RETRY_ZSET, 0, 0, withscores=True)
        if not next_entry:
            return 60.0
        _, next_score = next_entry[0]
        return max(0.25, min(30.0, float(next_score) - time.time()))

    async def dispatch_order(self, raw_order_id: str) -> bool:
        """Select nearest alive, eligible rider with strict active+pending < capacity."""
        try:
            order_id = uuid.UUID(raw_order_id)
        except ValueError:
            logger.warning("Ignoring invalid order_id in dispatch queue: %s", raw_order_id)
            return False

        settings = get_settings()
        redis = get_redis()
        factory = get_session_factory()
        now = datetime.now(timezone.utc)

        async with factory() as db:
            order_res = await db.execute(
                select(Order).where(Order.id == order_id).with_for_update(skip_locked=True)
            )
            order = order_res.scalar_one_or_none()
            if order is None:
                return False
            if order.status != OrderStatus.READY or order.assigned_rider_id is not None:
                return False

            # Skip if an active non-expired PENDING offer already exists for this order
            active_offer_res = await db.execute(
                select(DispatchOffer.id).where(
                    DispatchOffer.order_id == order.id,
                    DispatchOffer.status == OfferStatus.PENDING,
                    DispatchOffer.expires_at > now,
                )
            )
            if active_offer_res.first() is not None:
                return False

            restaurant = await get_cached_restaurant(db, order.restaurant_id)
            if restaurant is None:
                return False

            # Refresh READY backlog at most once every 2s instead of per-order COUNT(*)
            now_mono = time.monotonic()
            if now_mono - self._backlog_checked_at >= 2.0:
                backlog_res = await db.execute(
                    select(func.count(Order.id)).where(
                        Order.status == OrderStatus.READY,
                        Order.assigned_rider_id.is_(None),
                    )
                )
                self._ready_backlog = int(backlog_res.scalar() or 0)
                self._backlog_checked_at = now_mono
            ready_backlog = self._ready_backlog

            async def _fetch_alive_candidates(radius_km: float) -> list[tuple[uuid.UUID, float]]:
                geo_results = await redis.geosearch(
                    "riders:geo",
                    longitude=restaurant.lng,
                    latitude=restaurant.lat,
                    radius=radius_km,
                    unit="km",
                    sort="ASC",
                    withdist=True,
                )
                if not geo_results:
                    return []
                parsed: list[tuple[uuid.UUID, float]] = []
                for entry in geo_results:
                    if isinstance(entry, (list, tuple)):
                        m_id, dist_val = entry[0], float(entry[1])
                    else:
                        m_id, dist_val = entry, 0.0
                    try:
                        parsed.append((uuid.UUID(str(m_id)), dist_val))
                    except ValueError:
                        continue
                if not parsed:
                    return []
                pipe = redis.pipeline()
                for cid, _ in parsed:
                    pipe.exists(f"rider:alive:{cid}")
                alive_flags = await pipe.execute()
                return [(cid, d) for (cid, d), alive in zip(parsed, alive_flags) if alive]

            alive_pairs = await _fetch_alive_candidates(settings.DISPATCH_RADIUS_KM)

            # Exclude riders with active PENDING/REJECTED offers or EXPIRED offers still inside cooldown.
            cooldown_cutoff = now - timedelta(seconds=settings.OFFER_COOLDOWN_SECONDS)
            prior_offers_res = await db.execute(
                select(
                    DispatchOffer.rider_id,
                    DispatchOffer.status,
                    DispatchOffer.expires_at,
                ).where(
                    DispatchOffer.order_id == order.id,
                    DispatchOffer.status.in_(
                        [OfferStatus.EXPIRED, OfferStatus.REJECTED, OfferStatus.PENDING]
                    ),
                )
            )
            excluded_riders: set[uuid.UUID] = set()
            cooled_down_riders: set[uuid.UUID] = set()
            for r_id, o_status, o_exp in prior_offers_res.all():
                if o_status in (OfferStatus.PENDING, OfferStatus.REJECTED):
                    excluded_riders.add(r_id)
                elif o_status == OfferStatus.EXPIRED:
                    if o_exp > cooldown_cutoff:
                        excluded_riders.add(r_id)
                    else:
                        cooled_down_riders.add(r_id)

            async def _score_eligible(
                pairs: list[tuple[uuid.UUID, float]],
            ) -> tuple[list[uuid.UUID], int]:
                eligible_pairs = [(cid, d) for cid, d in pairs if cid not in excluded_riders]
                if not eligible_pairs:
                    return [], 0
                dist_by_id = dict(eligible_pairs)
                e_ids = [cid for cid, _ in eligible_pairs]

                riders_res = await db.execute(
                    select(Rider).where(
                        Rider.id.in_(e_ids),
                        Rider.is_online.is_(True),
                        Rider.active_orders < Rider.capacity,
                    )
                )
                rider_map = {r.id: r for r in riders_res.scalars().all()}
                if not rider_map:
                    return [], 0

                pending_counts_res = await db.execute(
                    select(DispatchOffer.rider_id, func.count(DispatchOffer.id))
                    .where(
                        DispatchOffer.rider_id.in_(list(rider_map.keys())),
                        DispatchOffer.status == OfferStatus.PENDING,
                        DispatchOffer.expires_at > now,
                    )
                    .group_by(DispatchOffer.rider_id)
                )
                pending_counts = dict(pending_counts_res.all())

                # Route batching lookup: riders with 1 active order from same restaurant
                # and compatible drop direction (<= 2.5 km between delivery points)
                busy_ids = [rid for rid, r in rider_map.items() if r.active_orders >= 1]
                batch_compatible_ids: set[uuid.UUID] = set()
                if busy_ids:
                    active_orders_res = await db.execute(
                        select(Order).where(
                            Order.assigned_rider_id.in_(busy_ids),
                            Order.status.in_([OrderStatus.READY, OrderStatus.PICKED_UP]),
                        )
                    )
                    for act in active_orders_res.scalars().all():
                        if act.restaurant_id != order.restaurant_id:
                            continue
                        drop_gap = haversine_km(
                            act.delivery_lat,
                            act.delivery_lng,
                            order.delivery_lat,
                            order.delivery_lng,
                        )
                        if drop_gap <= 2.5 and act.assigned_rider_id is not None:
                            batch_compatible_ids.add(act.assigned_rider_id)

                fresh_scored: list[tuple[float, uuid.UUID]] = []
                cooldown_scored: list[tuple[float, uuid.UUID]] = []
                free_slots = 0
                for cid in e_ids:
                    r = rider_map.get(cid)
                    if r is None:
                        continue
                    rem_slots = r.capacity - (r.active_orders + pending_counts.get(r.id, 0))
                    if rem_slots <= 0:
                        continue
                    free_slots += rem_slots
                    base_dist = dist_by_id.get(cid, 0.0)
                    # Route-aware scoring: boost compatible batches (-1.5 km), deprioritize incompatible active riders (+3.0 km)
                    if r.id in batch_compatible_ids:
                        eff_dist = base_dist - 1.5
                    elif r.active_orders >= 1:
                        eff_dist = base_dist + 3.0
                    else:
                        eff_dist = base_dist
                    if r.id in cooled_down_riders:
                        cooldown_scored.append((eff_dist, r.id))
                    else:
                        fresh_scored.append((eff_dist, r.id))

                fresh_scored.sort(key=lambda item: item[0])
                cooldown_scored.sort(key=lambda item: item[0])
                return [cid for _, cid in fresh_scored] + [cid for _, cid in cooldown_scored], free_slots

            ordered_candidates, free_slots = await _score_eligible(alive_pairs)

            # Compute zone surge multiplier and expand radius up to 1.5x during high backlog
            surge_multiplier = 1.0
            if free_slots == 0 or ready_backlog > max(free_slots, 1) * 0.7:
                surge_multiplier = 1.5
            elif ready_backlog > max(free_slots, 1) * 0.4:
                surge_multiplier = 1.25

            if not ordered_candidates and surge_multiplier > 1.0:
                expanded_pairs = await _fetch_alive_candidates(
                    settings.DISPATCH_RADIUS_KM * surge_multiplier
                )
                ordered_candidates, free_slots = await _score_eligible(expanded_pairs)

            zone_key = f"dispatch:surge:{round(restaurant.lat, 2)}:{round(restaurant.lng, 2)}"
            try:
                await redis.set(
                    zone_key,
                    json.dumps(
                        {
                            "surge_multiplier": surge_multiplier,
                            "ready_backlog": ready_backlog,
                            "available_slots": free_slots,
                            "effective_radius_km": round(
                                settings.DISPATCH_RADIUS_KM * surge_multiplier, 2
                            ),
                            "updated_at": now.isoformat(),
                        }
                    ),
                    ex=60,
                )
            except Exception:
                pass

            if not ordered_candidates:
                await self._schedule_retry(db, redis, order, now, contended=False)
                return False

            # Lock the chosen rider row atomically so parallel dispatch workers never exceed
            # active_orders + pending_offers <= capacity on the same rider.
            chosen_rider: Rider | None = None
            for cand_id in ordered_candidates:
                locked_res = await db.execute(
                    select(Rider)
                    .where(Rider.id == cand_id)
                    .with_for_update(skip_locked=True)
                )
                cand_rider = locked_res.scalar_one_or_none()
                if cand_rider is None or not cand_rider.is_online:
                    continue

                live_pending_res = await db.execute(
                    select(func.count(DispatchOffer.id)).where(
                        DispatchOffer.rider_id == cand_rider.id,
                        DispatchOffer.status == OfferStatus.PENDING,
                        DispatchOffer.expires_at > now,
                    )
                )
                live_pending = int(live_pending_res.scalar() or 0)
                if cand_rider.active_orders + live_pending < cand_rider.capacity:
                    chosen_rider = cand_rider
                    break

            if chosen_rider is None:
                await self._schedule_retry(db, redis, order, now, contended=True)
                return False

            offer = DispatchOffer(
                id=uuid.uuid4(),
                order_id=order.id,
                rider_id=chosen_rider.id,
                status=OfferStatus.PENDING,
                expires_at=now + timedelta(seconds=settings.OFFER_TIMEOUT_SECONDS),
            )
            db.add(offer)
            await db.commit()
            self._offers_created += 1
            return True

    async def reap_expired_offers(self) -> int:
        """Expire timed-out PENDING offers and re-enqueue READY unassigned orders."""
        settings = get_settings()
        factory = get_session_factory()
        redis = get_redis()
        now = datetime.now(timezone.utc)
        requeue_order_ids: set[str] = set()
        expired_count = 0

        async with factory() as db:
            expired_res = await db.execute(
                select(DispatchOffer)
                .where(
                    DispatchOffer.status == OfferStatus.PENDING,
                    DispatchOffer.expires_at <= now,
                )
                .with_for_update(skip_locked=True)
            )
            expired_offers = expired_res.scalars().all()
            if expired_offers:
                candidate_order_ids = {o.order_id for o in expired_offers}
                for offer in expired_offers:
                    offer.status = OfferStatus.EXPIRED
                expired_count = len(expired_offers)

                ready_orders_res = await db.execute(
                    select(Order.id).where(
                        Order.id.in_(list(candidate_order_ids)),
                        Order.status == OrderStatus.READY,
                        Order.assigned_rider_id.is_(None),
                    )
                )
                requeue_order_ids = {str(oid) for oid in ready_orders_res.scalars().all()}

            # Lost queue job recovery: fast scan (< 120m), plus 300s slow escalation recovery (< 48h)
            lost_cutoff = now - timedelta(seconds=4)
            now_mono = time.monotonic()
            run_escalation_sweep = (now_mono - self._last_escalation_sweep_mono) >= 300.0
            if run_escalation_sweep:
                stale_cutoff = now - timedelta(hours=48)
                self._last_escalation_sweep_mono = now_mono
            else:
                stale_cutoff = now - timedelta(minutes=120)
            active_pending_subq = (
                select(DispatchOffer.order_id)
                .where(
                    DispatchOffer.status == OfferStatus.PENDING,
                    DispatchOffer.expires_at > now,
                )
                .scalar_subquery()
            )
            orphan_res = await db.execute(
                select(Order.id)
                .where(
                    Order.status == OrderStatus.READY,
                    Order.assigned_rider_id.is_(None),
                    Order.updated_at <= lost_cutoff,
                    Order.updated_at >= stale_cutoff,
                    Order.id.notin_(active_pending_subq),
                )
                .order_by(Order.updated_at.desc())
                .limit(200)
            )
            orphan_order_ids = [str(oid) for oid in orphan_res.scalars().all()]

            # Keep DB is_online flag synchronized when heartbeats age past RIDER_OFFLINE_SECONDS
            offline_cutoff = now - timedelta(seconds=settings.RIDER_OFFLINE_SECONDS)
            await db.execute(
                update(Rider)
                .where(
                    Rider.is_online.is_(True),
                    Rider.last_ping_at.is_not(None),
                    Rider.last_ping_at < offline_cutoff,
                )
                .values(is_online=False)
            )

            await db.commit()

        try:
            if await redis.zcard("riders:geo") == 0:
                await self._rehydrate_online_riders_in_redis(redis)
        except Exception:
            pass

        expired_inflight: list[str] = []
        try:
            expired_inflight = await redis.zrangebyscore(
                DISPATCH_INFLIGHT_ZSET, min=0, max=time.time(), start=0, num=200
            )
            if expired_inflight:
                await redis.zrem(DISPATCH_INFLIGHT_ZSET, *expired_inflight)
                requeue_order_ids.update(expired_inflight)
        except Exception:
            pass

        candidates_to_check = [oid for oid in orphan_order_ids if oid not in requeue_order_ids]
        if candidates_to_check:
            check_pipe = redis.pipeline()
            for oid in candidates_to_check:
                check_pipe.zscore(DISPATCH_RETRY_ZSET, oid)
                check_pipe.sismember(DISPATCH_QUEUED_SET, oid)
                check_pipe.zscore(DISPATCH_INFLIGHT_ZSET, oid)
            check_results = await check_pipe.execute()

            need_guard: list[str] = []
            for idx, oid in enumerate(candidates_to_check):
                in_retry = check_results[idx * 3]
                in_queue = check_results[idx * 3 + 1]
                in_inflight = check_results[idx * 3 + 2]
                if in_retry is None and not in_queue and in_inflight is None:
                    need_guard.append(oid)

            if need_guard:
                guard_pipe = redis.pipeline()
                for oid in need_guard:
                    guard_pipe.set(f"dispatch:requeue_guard:{oid}", "1", ex=15, nx=True)
                guard_results = await guard_pipe.execute()
                for oid, claimed in zip(need_guard, guard_results):
                    if claimed:
                        requeue_order_ids.add(oid)

        if requeue_order_ids:
            await enqueue_dispatch_orders(redis, requeue_order_ids, prioritize=False)

        self._offers_expired += expired_count
        return expired_count
