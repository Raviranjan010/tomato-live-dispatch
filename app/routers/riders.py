from datetime import datetime, timezone
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import ActorContext, get_current_actor
from app.config import get_settings
from app.database import get_db
from app.exceptions import AppException
from app.models import DispatchOffer, OfferStatus, Order, OrderStatus, Restaurant, Rider, UserRole
from app.redis_client import get_redis
from app.schemas import (
    AcceptOfferResponse,
    RiderLocationRequest,
    RiderLocationResponse,
    RiderOfferItem,
    RiderOffersResponse,
)
from app.services.state_machine import (
    enqueue_dispatch_orders,
    get_cached_restaurant,
    publish_order_tracking_event,
)

router = APIRouter(prefix="/api/riders", tags=["riders"])


def _assert_rider_access(rider_id: uuid.UUID, actor: ActorContext) -> None:
    if actor.role == UserRole.admin:
        return
    if actor.role == UserRole.rider and actor.id == rider_id:
        return
    raise AppException(403, "FORBIDDEN", "Not authorized to act on behalf of this rider")


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def update_rider_location(
    rider_id: uuid.UUID,
    body: RiderLocationRequest,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> RiderLocationResponse:
    """Update rider GPS coordinates in DB & Redis GEO, refresh 60s heartbeat, and publish SSE updates."""
    _assert_rider_access(rider_id, actor)
    settings = get_settings()

    now = datetime.now(timezone.utc)
    res = await db.execute(
        update(Rider)
        .where(Rider.id == rider_id)
        .values(
            lat=body.lat,
            lng=body.lng,
            last_ping_at=now,
            is_online=True,
        )
        .returning(Rider)
    )
    rider = res.scalar_one_or_none()
    if rider is None:
        await db.rollback()
        raise AppException(404, "RIDER_NOT_FOUND", f"Rider {rider_id} not found")

    active_orders: list[Order] = []
    restaurants_by_id: dict[uuid.UUID, Restaurant] = {}
    if rider.active_orders > 0:
        active_orders_res = await db.execute(
            select(Order).where(
                Order.assigned_rider_id == rider_id,
                Order.status.in_([OrderStatus.ACCEPTED, OrderStatus.READY, OrderStatus.PICKED_UP]),
            )
        )
        active_orders = list(active_orders_res.scalars().all())
        for o in active_orders:
            if o.restaurant_id not in restaurants_by_id:
                rest = await get_cached_restaurant(db, o.restaurant_id)
                if rest is not None:
                    restaurants_by_id[o.restaurant_id] = rest
    await db.commit()

    redis = get_redis()
    try:
        pipe = redis.pipeline()
        pipe.geoadd("riders:geo", [body.lng, body.lat, str(rider_id)])
        pipe.set(f"rider:alive:{rider_id}", "1", ex=settings.RIDER_OFFLINE_SECONDS)
        await pipe.execute()
    except Exception as exc:
        raise AppException(503, "REDIS_UNAVAILABLE", "Location store temporarily unavailable") from exc

    for order in active_orders:
        await publish_order_tracking_event(
            redis,
            order,
            rider,
            event_type="location_update",
            restaurant=restaurants_by_id.get(order.restaurant_id),
        )

    return RiderLocationResponse(
        rider_id=rider.id,
        lat=body.lat,
        lng=body.lng,
        is_online=True,
        last_ping_at=now,
        published_orders=len(active_orders),
    )


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: uuid.UUID,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    """Return PENDING, non-expired dispatch offers for the rider."""
    _assert_rider_access(rider_id, actor)
    now = datetime.now(timezone.utc)

    res = await db.execute(
        select(DispatchOffer)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING,
            DispatchOffer.expires_at > now,
        )
        .order_by(DispatchOffer.created_at.asc())
    )
    offers = res.scalars().all()
    return RiderOffersResponse(
        offers=[
            RiderOfferItem(offer_id=o.id, order_id=o.order_id, expires_at=o.expires_at)
            for o in offers
        ]
    )


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def accept_dispatch_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> AcceptOfferResponse:
    """Atomically accept a dispatch offer inside a single PostgreSQL transaction."""
    _assert_rider_access(rider_id, actor)
    now = datetime.now(timezone.utc)

    # 0. Resolve offer's order_id without locking first so canonical lock order
    # matches cancel/dispatch: Order -> DispatchOffer -> Rider (deadlock-free).
    meta_res = await db.execute(
        select(DispatchOffer.order_id, DispatchOffer.rider_id).where(DispatchOffer.id == offer_id)
    )
    meta = meta_res.first()
    if meta is None:
        raise AppException(404, "OFFER_NOT_FOUND", f"Dispatch offer {offer_id} not found")
    if meta.rider_id != rider_id:
        raise AppException(403, "FORBIDDEN", "Offer does not belong to this rider")

    # 1. Lock order row FIRST (FOR UPDATE)
    order_res = await db.execute(
        select(Order).where(Order.id == meta.order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppException(404, "ORDER_NOT_FOUND", "Associated order not found")

    # 2. Lock dispatch_offer row SECOND (FOR UPDATE)
    offer_res = await db.execute(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        raise AppException(404, "OFFER_NOT_FOUND", f"Dispatch offer {offer_id} not found")
    if offer.status != OfferStatus.PENDING:
        raise AppException(409, "OFFER_NOT_PENDING", f"Offer is already {offer.status.value}")
    if offer.expires_at <= now:
        offer.status = OfferStatus.EXPIRED
        await db.commit()
        raise AppException(409, "OFFER_EXPIRED", "Dispatch offer has expired")

    if order.status != OrderStatus.READY:
        raise AppException(409, "ORDER_NOT_DISPATCHABLE", f"Order is in {order.status.value} status")
    if order.assigned_rider_id is not None:
        offer.status = OfferStatus.EXPIRED
        await db.commit()
        raise AppException(409, "ORDER_ALREADY_ASSIGNED", "Order has already been assigned to a rider")

    # 3. Lock rider row THIRD (FOR UPDATE)
    rider_res = await db.execute(
        select(Rider).where(Rider.id == rider_id).with_for_update()
    )
    rider = rider_res.scalar_one_or_none()
    if rider is None:
        raise AppException(404, "RIDER_NOT_FOUND", f"Rider {rider_id} not found")
    if rider.active_orders >= rider.capacity:
        raise AppException(
            409,
            "RIDER_AT_CAPACITY",
            f"Rider has reached maximum capacity ({rider.active_orders}/{rider.capacity})",
        )

    # 4. Atomic updates within the same transaction
    offer.status = OfferStatus.ACCEPTED
    sibling_ids_res = await db.execute(
        select(DispatchOffer.id)
        .where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.id != offer.id,
            DispatchOffer.status == OfferStatus.PENDING,
        )
        .with_for_update(skip_locked=True)
    )
    sibling_ids = list(sibling_ids_res.scalars().all())
    if sibling_ids:
        await db.execute(
            update(DispatchOffer)
            .where(DispatchOffer.id.in_(sibling_ids))
            .values(status=OfferStatus.EXPIRED)
        )
    order.assigned_rider_id = rider_id
    order.updated_at = now
    rider.active_orders += 1

    restaurant = await get_cached_restaurant(db, order.restaurant_id)

    await db.commit()

    redis = get_redis()
    await publish_order_tracking_event(
        redis, order, rider, event_type="rider_assigned", restaurant=restaurant
    )

    return AcceptOfferResponse(
        offer_id=offer.id,
        order_id=order.id,
        rider_id=rider_id,
        status=OfferStatus.ACCEPTED.value,
        active_orders=rider.active_orders,
    )


@router.post("/{rider_id}/offers/{offer_id}/reject")
async def reject_dispatch_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> dict:
    """Explicitly reject a pending offer and re-enqueue the order for the next rider."""
    _assert_rider_access(rider_id, actor)
    now = datetime.now(timezone.utc)

    # Canonical lock order: Order -> DispatchOffer
    meta_res = await db.execute(
        select(DispatchOffer.order_id, DispatchOffer.rider_id).where(DispatchOffer.id == offer_id)
    )
    meta = meta_res.first()
    if meta is None:
        raise AppException(404, "OFFER_NOT_FOUND", f"Dispatch offer {offer_id} not found")
    if meta.rider_id != rider_id:
        raise AppException(403, "FORBIDDEN", "Offer does not belong to this rider")

    order_res = await db.execute(select(Order).where(Order.id == meta.order_id).with_for_update())
    order = order_res.scalar_one_or_none()

    offer_res = await db.execute(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        raise AppException(404, "OFFER_NOT_FOUND", f"Dispatch offer {offer_id} not found")
    if offer.status != OfferStatus.PENDING:
        raise AppException(409, "OFFER_NOT_PENDING", f"Offer is already {offer.status.value}")

    offer.status = OfferStatus.EXPIRED if offer.expires_at <= now else OfferStatus.REJECTED

    should_requeue = (
        order is not None
        and order.status == OrderStatus.READY
        and order.assigned_rider_id is None
    )

    await db.commit()

    if should_requeue:
        try:
            redis = get_redis()
            await enqueue_dispatch_orders(redis, [str(offer.order_id)], prioritize=True)
        except Exception:
            pass

    return {"offer_id": str(offer.id), "status": offer.status.value, "requeued": should_requeue}
