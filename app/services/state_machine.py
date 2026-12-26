from datetime import datetime, timezone
import json
import logging
import time
import uuid

import redis.asyncio as aioredis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import ActorContext
from app.exceptions import AppException
from app.models import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
    UserRole,
)
from app.services.geo import compute_order_eta

DISPATCH_QUEUE_KEY = "dispatch:queue"
DISPATCH_QUEUED_SET = "dispatch:queued"
DISPATCH_RETRY_ZSET = "dispatch:retry"
DISPATCH_INFLIGHT_ZSET = "dispatch:inflight"


async def enqueue_dispatch_orders(
    redis: aioredis.Redis,
    order_ids: list[str] | set[str],
    prioritize: bool = False,
) -> int:
    """Enqueue unique order IDs into Redis dispatch queue without duplicating pending entries."""
    unique_ids = list(dict.fromkeys(str(oid) for oid in order_ids if oid))
    if not unique_ids:
        return 0

    pipe = redis.pipeline()
    for oid in unique_ids:
        pipe.sadd(DISPATCH_QUEUED_SET, oid)
    added_flags = await pipe.execute()

    new_ids = [oid for oid, added in zip(unique_ids, added_flags) if added]
    if not new_ids:
        return 0

    push_pipe = redis.pipeline()
    for oid in new_ids:
        if prioritize:
            push_pipe.lpush(DISPATCH_QUEUE_KEY, oid)
        else:
            push_pipe.rpush(DISPATCH_QUEUE_KEY, oid)
    await push_pipe.execute()
    return len(new_ids)

# Valid non-cancellation edges in the order lifecycle
_VALID_FORWARD_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PLACED: {OrderStatus.ACCEPTED},
    OrderStatus.ACCEPTED: {OrderStatus.READY},
    OrderStatus.READY: {OrderStatus.PICKED_UP},
    OrderStatus.PICKED_UP: {OrderStatus.DELIVERED},
    OrderStatus.DELIVERED: set(),
    OrderStatus.CANCELLED: set(),
}

_TERMINAL_STATUSES = {OrderStatus.DELIVERED, OrderStatus.CANCELLED}
logger = logging.getLogger(__name__)
_RESTAURANT_CACHE: dict[uuid.UUID, tuple[float, Restaurant]] = {}
_RESTAURANT_CACHE_TTL_S = 300.0


async def get_cached_restaurant(db: AsyncSession, restaurant_id: uuid.UUID) -> Restaurant | None:
    """Fetch Restaurant with a short in-process TTL cache to avoid repeated lookups."""
    now_mono = time.monotonic()
    cached = _RESTAURANT_CACHE.get(restaurant_id)
    if cached is not None and (now_mono - cached[0]) < _RESTAURANT_CACHE_TTL_S:
        return cached[1]
    res = await db.execute(select(Restaurant).where(Restaurant.id == restaurant_id))
    restaurant = res.scalar_one_or_none()
    if restaurant is not None:
        if len(_RESTAURANT_CACHE) > 2000:
            _RESTAURANT_CACHE.clear()
        _RESTAURANT_CACHE[restaurant_id] = (now_mono, restaurant)
    return restaurant


def track_channel(order_id: uuid.UUID | str) -> str:
    """Return Redis Pub/Sub channel name for an order's live stream."""
    return f"order:track:{order_id}"


async def publish_order_tracking_event(
    redis: aioredis.Redis,
    order: Order,
    rider: Rider | None = None,
    event_type: str = "status_update",
    restaurant: Restaurant | None = None,
) -> None:
    """Publish live order status, rider coordinates, and Haversine ETA to Redis Pub/Sub."""
    rider_lat = rider.lat if rider else None
    rider_lng = rider.lng if rider else None
    distance_km, eta_minutes = compute_order_eta(order, rider, restaurant)

    payload = {
        "event": event_type,
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "assigned_rider_id": str(order.assigned_rider_id) if order.assigned_rider_id else None,
        "rider_lat": rider_lat,
        "rider_lng": rider_lng,
        "delivery_lat": order.delivery_lat,
        "delivery_lng": order.delivery_lng,
        "distance_km": distance_km,
        "eta_minutes": eta_minutes,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    try:
        await redis.publish(track_channel(order.id), json.dumps(payload))
    except Exception as exc:
        logger.warning("Failed to publish tracking event for order %s: %s", order.id, exc)


async def transition_order_status(
    db: AsyncSession,
    redis: aioredis.Redis,
    order_id: uuid.UUID,
    target_status: OrderStatus,
    actor: ActorContext,
    reason: str | None = None,
) -> tuple[Order, OrderStatus]:
    """Execute a role-checked, concurrency-safe order state transition."""
    result = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = result.scalar_one_or_none()
    if order is None:
        raise AppException(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")

    from_status = order.status
    if from_status == target_status:
        raise AppException(
            409,
            "INVALID_STATE_TRANSITION",
            f"Order is already in {target_status.value} status",
        )

    if from_status in _TERMINAL_STATUSES:
        raise AppException(
            409,
            "INVALID_STATE_TRANSITION",
            f"Cannot transition from terminal status {from_status.value} to {target_status.value}",
        )

    if target_status != OrderStatus.CANCELLED:
        allowed_next = _VALID_FORWARD_TRANSITIONS.get(from_status, set())
        if target_status not in allowed_next:
            raise AppException(
                409,
                "INVALID_STATE_TRANSITION",
                f"Illegal status transition from {from_status.value} to {target_status.value}",
            )

    now = datetime.now(timezone.utc)
    enqueue_dispatch = False
    assigned_rider: Rider | None = None

    if target_status == OrderStatus.ACCEPTED:
        if actor.role not in (UserRole.restaurant, UserRole.admin):
            raise AppException(403, "FORBIDDEN", "Only the restaurant or admin can accept orders")
        if actor.role == UserRole.restaurant and order.restaurant_id != actor.id:
            raise AppException(403, "FORBIDDEN", "Restaurant does not own this order")
        if order.payment_status != PaymentStatus.PAID:
            raise AppException(
                409,
                "PAYMENT_REQUIRED",
                "Order cannot be accepted until payment_status is PAID",
            )
        order.accepted_at = now

    elif target_status == OrderStatus.READY:
        if actor.role not in (UserRole.restaurant, UserRole.admin):
            raise AppException(403, "FORBIDDEN", "Only the restaurant or admin can mark orders READY")
        if actor.role == UserRole.restaurant and order.restaurant_id != actor.id:
            raise AppException(403, "FORBIDDEN", "Restaurant does not own this order")
        order.ready_at = now
        enqueue_dispatch = True

    elif target_status == OrderStatus.PICKED_UP:
        if actor.role not in (UserRole.rider, UserRole.admin):
            raise AppException(403, "FORBIDDEN", "Only the assigned rider or admin can mark PICKED_UP")
        if order.assigned_rider_id is None:
            raise AppException(409, "RIDER_NOT_ASSIGNED", "Order has no assigned rider yet")
        if actor.role == UserRole.rider and order.assigned_rider_id != actor.id:
            raise AppException(403, "FORBIDDEN", "Rider is not assigned to this order")

    elif target_status == OrderStatus.DELIVERED:
        if actor.role not in (UserRole.rider, UserRole.admin):
            raise AppException(403, "FORBIDDEN", "Only the assigned rider or admin can mark DELIVERED")
        if order.assigned_rider_id is None:
            raise AppException(409, "RIDER_NOT_ASSIGNED", "Order has no assigned rider")
        if actor.role == UserRole.rider and order.assigned_rider_id != actor.id:
            raise AppException(403, "FORBIDDEN", "Rider is not assigned to this order")

        rider_res = await db.execute(
            select(Rider).where(Rider.id == order.assigned_rider_id).with_for_update()
        )
        assigned_rider = rider_res.scalar_one_or_none()
        if assigned_rider is not None and assigned_rider.active_orders > 0:
            assigned_rider.active_orders -= 1
        order.delivered_at = now

    elif target_status == OrderStatus.CANCELLED:
        if actor.role == UserRole.rider:
            raise AppException(403, "FORBIDDEN", "Riders cannot cancel orders")
        if actor.role == UserRole.customer:
            if order.customer_id != actor.id:
                raise AppException(403, "FORBIDDEN", "Customer does not own this order")
            if from_status not in (OrderStatus.PLACED, OrderStatus.ACCEPTED):
                raise AppException(
                    409,
                    "CANCELLATION_NOT_ALLOWED",
                    f"Customers cannot cancel orders in {from_status.value} status",
                )
        elif actor.role == UserRole.restaurant:
            if order.restaurant_id != actor.id:
                raise AppException(403, "FORBIDDEN", "Restaurant does not own this order")
            if from_status not in (OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.READY):
                raise AppException(
                    409,
                    "CANCELLATION_NOT_ALLOWED",
                    f"Restaurants cannot cancel orders in {from_status.value} status",
                )
        elif actor.role != UserRole.admin:
            raise AppException(403, "FORBIDDEN", "Not authorized to cancel this order")

        # Expire any active dispatch offers for this order
        await db.execute(
            update(DispatchOffer)
            .where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING,
            )
            .values(status=OfferStatus.EXPIRED)
        )

        # Release rider capacity if a rider was already assigned
        if order.assigned_rider_id is not None:
            rider_res = await db.execute(
                select(Rider).where(Rider.id == order.assigned_rider_id).with_for_update()
            )
            assigned_rider = rider_res.scalar_one_or_none()
            if assigned_rider is not None and assigned_rider.active_orders > 0:
                assigned_rider.active_orders -= 1

    order.status = target_status
    order.updated_at = now

    if assigned_rider is None and order.assigned_rider_id is not None:
        rider_res = await db.execute(select(Rider).where(Rider.id == order.assigned_rider_id))
        assigned_rider = rider_res.scalar_one_or_none()

    restaurant: Restaurant | None = None
    if assigned_rider is not None:
        restaurant = await get_cached_restaurant(db, order.restaurant_id)

    db.add(
        OrderEvent(
            order_id=order.id,
            from_status=from_status.value,
            to_status=target_status.value,
            actor_id=actor.id,
            reason=reason,
        )
    )

    await db.commit()
    await db.refresh(order)

    if enqueue_dispatch:
        try:
            await enqueue_dispatch_orders(redis, [str(order.id)], prioritize=True)
        except Exception as exc:
            logger.warning(
                "Dispatch enqueue failed after READY commit for order %s; reaper will recover: %s",
                order.id,
                exc,
            )

    await publish_order_tracking_event(
        redis, order, assigned_rider, event_type="status_update", restaurant=restaurant
    )
    return order, from_status
