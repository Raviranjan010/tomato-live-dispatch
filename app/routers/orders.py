import asyncio
from datetime import datetime, timezone
import json
import uuid

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import desc, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import ActorContext, get_current_actor
from app.database import get_db
from app.exceptions import AppException
from app.models import (
    Order,
    OrderEvent,
    OrderStatus,
    Restaurant,
    Rider,
    UserRole,
)
from app.redis_client import get_redis
from app.schemas import (
    CreateOrderRequest,
    OrderResponse,
    OrderStatusUpdateRequest,
    OrderStatusUpdateResponse,
)
from app.services.geo import compute_order_eta
from app.services.state_machine import track_channel, transition_order_status

router = APIRouter(prefix="/api/orders", tags=["orders"])


def _assert_order_visibility(order: Order, actor: ActorContext) -> None:
    if actor.role == UserRole.admin:
        return
    if actor.role == UserRole.customer and order.customer_id == actor.id:
        return
    if actor.role == UserRole.restaurant and order.restaurant_id == actor.id:
        return
    if actor.role == UserRole.rider and order.assigned_rider_id == actor.id:
        return
    raise AppException(403, "FORBIDDEN", "You do not have access to this order")


@router.get("", response_model=list[OrderResponse])
async def list_orders(
    limit: int = Query(default=25, ge=1, le=200),
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> list[OrderResponse]:
    """List recent orders visible to the authenticated actor."""
    stmt = select(Order).order_by(desc(Order.created_at)).limit(limit)
    if actor.role == UserRole.customer:
        stmt = stmt.where(Order.customer_id == actor.id)
    elif actor.role == UserRole.restaurant:
        stmt = stmt.where(Order.restaurant_id == actor.id)
    elif actor.role == UserRole.rider:
        stmt = stmt.where(Order.assigned_rider_id == actor.id)

    res = await db.execute(stmt)
    orders = res.scalars().all()
    return [OrderResponse.model_validate(o) for o in orders]


@router.post("", response_model=OrderResponse, status_code=201)
async def create_order(
    body: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse | JSONResponse:
    """Create a new order idempotently using the Idempotency-Key header."""
    if not idempotency_key or not idempotency_key.strip():
        raise AppException(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")
    key = idempotency_key.strip()

    if actor.role not in (UserRole.customer, UserRole.admin):
        raise AppException(403, "FORBIDDEN", "Only customers or admins can place orders")

    existing_res = await db.execute(select(Order).where(Order.idempotency_key == key))
    existing = existing_res.scalar_one_or_none()
    if existing is not None:
        if actor.role == UserRole.customer and existing.customer_id != actor.id:
            raise AppException(409, "IDEMPOTENCY_KEY_CONFLICT", "Idempotency-Key belongs to another customer")
        return JSONResponse(
            status_code=200,
            content=OrderResponse.model_validate(existing).model_dump(mode="json"),
        )

    rest_res = await db.execute(select(Restaurant.id).where(Restaurant.id == body.restaurant_id))
    if rest_res.scalar_one_or_none() is None:
        raise AppException(404, "RESTAURANT_NOT_FOUND", f"Restaurant {body.restaurant_id} not found")

    order = Order(
        id=uuid.uuid4(),
        customer_id=actor.id,
        restaurant_id=body.restaurant_id,
        status=OrderStatus.PLACED,
        total=body.total,
        delivery_lat=body.delivery_lat,
        delivery_lng=body.delivery_lng,
        idempotency_key=key,
    )
    db.add(order)
    db.add(
        OrderEvent(
            order_id=order.id,
            from_status=None,
            to_status=OrderStatus.PLACED.value,
            actor_id=actor.id,
            reason="Order placed",
        )
    )

    try:
        await db.commit()
        await db.refresh(order)
    except IntegrityError:
        await db.rollback()
        retry_res = await db.execute(select(Order).where(Order.idempotency_key == key))
        existing_after_race = retry_res.scalar_one_or_none()
        if existing_after_race is not None:
            if actor.role == UserRole.customer and existing_after_race.customer_id != actor.id:
                raise AppException(409, "IDEMPOTENCY_KEY_CONFLICT", "Idempotency-Key belongs to another customer")
            return JSONResponse(
                status_code=200,
                content=OrderResponse.model_validate(existing_after_race).model_dump(mode="json"),
            )
        raise

    response.status_code = 201
    return OrderResponse.model_validate(order)


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: uuid.UUID,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    """Fetch order details by ID."""
    res = await db.execute(select(Order).where(Order.id == order_id))
    order = res.scalar_one_or_none()
    if order is None:
        raise AppException(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _assert_order_visibility(order, actor)
    return OrderResponse.model_validate(order)


@router.post("/{order_id}/status", response_model=OrderStatusUpdateResponse)
async def update_order_status(
    order_id: uuid.UUID,
    body: OrderStatusUpdateRequest,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> OrderStatusUpdateResponse:
    """Advance or cancel an order through the role-checked state machine."""
    redis = get_redis()
    order, from_status = await transition_order_status(
        db=db,
        redis=redis,
        order_id=order_id,
        target_status=body.status,
        actor=actor,
        reason=body.reason,
    )
    return OrderStatusUpdateResponse(
        id=order.id,
        from_status=from_status,
        status=order.status,
        payment_status=order.payment_status,
        assigned_rider_id=order.assigned_rider_id,
        updated_at=order.updated_at,
    )


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: uuid.UUID,
    request: Request,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> StreamingResponse:
    """SSE stream subscribing to Redis Pub/Sub channel order:track:{id}."""
    res = await db.execute(select(Order).where(Order.id == order_id))
    order = res.scalar_one_or_none()
    if order is None:
        raise AppException(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _assert_order_visibility(order, actor)

    rider: Rider | None = None
    if order.assigned_rider_id is not None:
        rider_res = await db.execute(select(Rider).where(Rider.id == order.assigned_rider_id))
        rider = rider_res.scalar_one_or_none()

    rest_res = await db.execute(select(Restaurant).where(Restaurant.id == order.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()

    rider_lat = rider.lat if rider else None
    rider_lng = rider.lng if rider else None
    distance_km, eta_minutes = compute_order_eta(order, rider, restaurant)

    initial_snapshot = {
        "event": "snapshot",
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
    is_already_terminal = order.status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED)

    # Release the DB connection back to the pool before starting the long-lived SSE stream
    await db.close()

    async def event_generator():
        yield f"data: {json.dumps(initial_snapshot)}\n\n"
        if is_already_terminal:
            return

        redis = get_redis()
        pubsub = redis.pubsub()
        channel = track_channel(order_id)
        await pubsub.subscribe(channel)
        try:
            last_keepalive = asyncio.get_running_loop().time()
            while True:
                if await request.is_disconnected():
                    break
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is not None and msg.get("type") == "message":
                    raw_data = msg["data"]
                    yield f"data: {raw_data}\n\n"
                    try:
                        parsed = json.loads(raw_data)
                        if parsed.get("status") in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value):
                            break
                    except json.JSONDecodeError:
                        pass
                    last_keepalive = asyncio.get_running_loop().time()
                else:
                    now_loop = asyncio.get_running_loop().time()
                    if now_loop - last_keepalive >= 15.0:
                        yield ": keepalive\n\n"
                        last_keepalive = now_loop
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
