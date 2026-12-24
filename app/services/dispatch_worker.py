import asyncio
from datetime import datetime, timedelta, timezone
import logging
import time
import uuid

from sqlalchemy import func, select, update

from app.config import get_settings
from app.database import get_session_factory
from app.models import DispatchOffer, OfferStatus, Order, OrderStatus, Restaurant, Rider
from app.redis_client import get_redis
from app.services.state_machine import DISPATCH_QUEUE_KEY, DISPATCH_RETRY_ZSET

logger = logging.getLogger(__name__)


class DispatchManager:
    """Runs concurrent Redis dispatch workers and the expired-offer reaper inside FastAPI lifespan."""

    def __init__(self) -> None:
        self._stop_event = asyncio.Event()
        self._worker_tasks: list[asyncio.Task] = []
        self._reaper_task: asyncio.Task | None = None
        self._retry_task: asyncio.Task | None = None

    async def start(self) -> None:
        """Start background worker pool, retry flusher, and reaper asyncio tasks."""
        settings = get_settings()
        self._stop_event.clear()
        worker_count = max(1, settings.DISPATCH_WORKERS)
        self._worker_tasks = [
            asyncio.create_task(self._worker_loop(), name=f"dispatch-worker-{i}")
            for i in range(worker_count)
        ]
        self._reaper_task = asyncio.create_task(self._reaper_loop(), name="offer-reaper")
        self._retry_task = asyncio.create_task(self._retry_loop(), name="dispatch-retry-flusher")
        logger.info("DispatchManager started %d workers, retry flusher, and reaper", worker_count)

    async def stop(self) -> None:
        """Gracefully stop background tasks on application shutdown."""
        self._stop_event.set()
        tasks = [*self._worker_tasks]
        if self._reaper_task is not None:
            tasks.append(self._reaper_task)
        if self._retry_task is not None:
            tasks.append(self._retry_task)
        for task in tasks:
            if not task.done():
                task.cancel()
        for task in tasks:
            if not task.done():
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._worker_tasks.clear()
        logger.info("DispatchManager stopped cleanly")

    async def _worker_loop(self) -> None:
        """Consume order IDs from Redis dispatch queue and create timed offers."""
        redis = get_redis()
        while not self._stop_event.is_set():
            try:
                item = await redis.blpop(DISPATCH_QUEUE_KEY, timeout=1)
                if item is None:
                    continue
                _, raw_order_id = item
                await self.dispatch_order(raw_order_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Error in dispatch worker loop: %s", exc)
                await asyncio.sleep(0.5)

    async def _retry_loop(self) -> None:
        """Flush delayed retry orders back into dispatch:queue every 0.5s."""
        while not self._stop_event.is_set():
            try:
                await self._flush_due_retries()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Error in dispatch retry loop: %s", exc)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                continue

    async def _reaper_loop(self) -> None:
        """Expire timed-out PENDING offers and re-enqueue unassigned READY orders."""
        settings = get_settings()
        interval = max(0.5, settings.REAPER_INTERVAL_SECONDS)
        while not self._stop_event.is_set():
            try:
                await self.reap_expired_offers()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Error in offer reaper loop: %s", exc)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue

    async def _flush_due_retries(self) -> None:
        """Move delayed retry orders whose backoff expired back into dispatch:queue."""
        redis = get_redis()
        now_ts = time.time()
        due_ids = await redis.zrangebyscore(DISPATCH_RETRY_ZSET, min=0, max=now_ts, start=0, num=200)
        if not due_ids:
            return
        pipe = redis.pipeline()
        for oid in due_ids:
            pipe.zrem(DISPATCH_RETRY_ZSET, oid)
            pipe.rpush(DISPATCH_QUEUE_KEY, oid)
        await pipe.execute()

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

            rest_res = await db.execute(
                select(Restaurant).where(Restaurant.id == order.restaurant_id)
            )
            restaurant = rest_res.scalar_one_or_none()
            if restaurant is None:
                return False

            geo_results = await redis.geosearch(
                "riders:geo",
                longitude=restaurant.lng,
                latitude=restaurant.lat,
                radius=settings.DISPATCH_RADIUS_KM,
                unit="km",
                sort="ASC",
                withdist=True,
            )

            if not geo_results:
                await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + 0.5})
                return False

            candidate_ids_ordered: list[uuid.UUID] = []
            for entry in geo_results:
                member_id = entry[0] if isinstance(entry, (list, tuple)) else entry
                try:
                    candidate_ids_ordered.append(uuid.UUID(str(member_id)))
                except ValueError:
                    continue

            if not candidate_ids_ordered:
                await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + 0.5})
                return False

            # Check Redis heartbeat key rider:alive:{id} in one pipeline
            pipe = redis.pipeline()
            for cid in candidate_ids_ordered:
                pipe.exists(f"rider:alive:{cid}")
            alive_flags = await pipe.execute()

            alive_ids = [cid for cid, alive in zip(candidate_ids_ordered, alive_flags) if alive]
            if not alive_ids:
                await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + 0.5})
                return False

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

            eligible_ids = [cid for cid in alive_ids if cid not in excluded_riders]
            if not eligible_ids:
                await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + 0.5})
                return False

            # Pre-filter candidates by online status and active + pending < capacity
            riders_res = await db.execute(
                select(Rider).where(
                    Rider.id.in_(eligible_ids),
                    Rider.is_online.is_(True),
                    Rider.active_orders < Rider.capacity,
                )
            )
            rider_map = {r.id: r for r in riders_res.scalars().all()}
            if not rider_map:
                await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + 0.5})
                return False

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

            # Strictly enforce active_orders + pending_offers < capacity.
            # Order candidates: fresh riders first, then cooled-down previously expired riders,
            # preserving nearest distance and preferring least-loaded riders within the same tier.
            fresh_candidates = []
            cooldown_candidates = []
            for cid in eligible_ids:
                r = rider_map.get(cid)
                if r is None:
                    continue
                if r.active_orders + pending_counts.get(r.id, 0) >= r.capacity:
                    continue
                if r.id in cooled_down_riders:
                    cooldown_candidates.append(r.id)
                else:
                    fresh_candidates.append(r.id)

            ordered_candidates = fresh_candidates + cooldown_candidates
            if not ordered_candidates:
                await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + 0.5})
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
                await redis.zadd(DISPATCH_RETRY_ZSET, {str(order.id): time.time() + 0.5})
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

            # Lost queue job recovery: find READY unassigned orders older than 4s with no active PENDING offer
            lost_cutoff = now - timedelta(seconds=4)
            active_pending_subq = (
                select(DispatchOffer.order_id)
                .where(
                    DispatchOffer.status == OfferStatus.PENDING,
                    DispatchOffer.expires_at > now,
                )
                .scalar_subquery()
            )
            orphan_res = await db.execute(
                select(Order.id).where(
                    Order.status == OrderStatus.READY,
                    Order.assigned_rider_id.is_(None),
                    Order.updated_at <= lost_cutoff,
                    Order.id.notin_(active_pending_subq),
                )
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

        for oid in orphan_order_ids:
            if oid in requeue_order_ids:
                continue
            in_retry = await redis.zscore(DISPATCH_RETRY_ZSET, oid)
            if in_retry is None:
                claimed = await redis.set(f"dispatch:requeue_guard:{oid}", "1", ex=4, nx=True)
                if claimed:
                    requeue_order_ids.add(oid)

        if requeue_order_ids:
            pipe = redis.pipeline()
            for oid in requeue_order_ids:
                pipe.rpush(DISPATCH_QUEUE_KEY, oid)
            await pipe.execute()

        return expired_count
