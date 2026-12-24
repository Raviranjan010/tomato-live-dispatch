from datetime import datetime, timezone
import logging
from typing import Any
import uuid

from google import genai
from google.genai import types
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.models import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
)
from app.redis_client import get_redis
from app.services.geo import estimate_eta_minutes

logger = logging.getLogger(__name__)

_SYSTEM_INSTRUCTION = (
    "You are Tomato Live's order support specialist. "
    "CRITICAL RULES: Never invent, guess, or fabricate an order status, payment status, "
    "rider location, ETA, or delay reason. You MUST invoke the provided tools "
    "(`get_order_status`, `get_rider_location`, `classify_delay_reason`) to look up "
    "live PostgreSQL and Redis state before answering. If an order or rider is not found, "
    "state clearly that it was not found. Keep responses concise, accurate, and grounded in tool output."
)

_TOOL_DECLARATIONS = [
    types.FunctionDeclaration(
        name="get_order_status",
        description="Fetch authoritative order status, payment status, timestamps, restaurant, and assigned rider from PostgreSQL.",
        parameters_json_schema={
            "type": "object",
            "properties": {
                "order_id": {
                    "type": "string",
                    "description": "UUID of the order to inspect",
                }
            },
            "required": ["order_id"],
        },
    ),
    types.FunctionDeclaration(
        name="get_rider_location",
        description="Fetch the rider's live GPS coordinates, Redis heartbeat online status, and active order count.",
        parameters_json_schema={
            "type": "object",
            "properties": {
                "rider_id": {
                    "type": "string",
                    "description": "UUID of the rider to inspect",
                }
            },
            "required": ["rider_id"],
        },
    ),
    types.FunctionDeclaration(
        name="classify_delay_reason",
        description="Diagnose and classify why an order may be delayed based on payment, restaurant prep time, dispatch offers, and rider heartbeat.",
        parameters_json_schema={
            "type": "object",
            "properties": {
                "order_id": {
                    "type": "string",
                    "description": "UUID of the order to analyze for delays",
                }
            },
            "required": ["order_id"],
        },
    ),
]


async def get_order_status_tool(db: AsyncSession, order_id: str) -> dict[str, Any]:
    """Tool: fetch grounded order state and recent events from PostgreSQL."""
    try:
        oid = uuid.UUID(order_id)
    except ValueError:
        return {"found": False, "error": f"Invalid order_id UUID: {order_id}"}

    res = await db.execute(select(Order).where(Order.id == oid))
    order = res.scalar_one_or_none()
    if order is None:
        return {"found": False, "error": f"Order {order_id} not found"}

    rest_res = await db.execute(select(Restaurant).where(Restaurant.id == order.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()

    events_res = await db.execute(
        select(OrderEvent)
        .where(OrderEvent.order_id == oid)
        .order_by(OrderEvent.created_at.desc())
        .limit(5)
    )
    events = [
        {
            "from_status": ev.from_status,
            "to_status": ev.to_status,
            "reason": ev.reason,
            "created_at": ev.created_at.isoformat(),
        }
        for ev in events_res.scalars().all()
    ]

    return {
        "found": True,
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "total": float(round(order.total, 2)),
        "assigned_rider_id": str(order.assigned_rider_id) if order.assigned_rider_id else None,
        "restaurant": {
            "id": str(restaurant.id) if restaurant else str(order.restaurant_id),
            "name": restaurant.name if restaurant else None,
            "lat": restaurant.lat if restaurant else None,
            "lng": restaurant.lng if restaurant else None,
        },
        "delivery_lat": order.delivery_lat,
        "delivery_lng": order.delivery_lng,
        "created_at": order.created_at.isoformat(),
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "recent_events": events,
    }


async def get_rider_location_tool(db: AsyncSession, rider_id: str) -> dict[str, Any]:
    """Tool: fetch live rider location and heartbeat from Redis + PostgreSQL."""
    try:
        rid = uuid.UUID(rider_id)
    except ValueError:
        return {"found": False, "error": f"Invalid rider_id UUID: {rider_id}"}

    res = await db.execute(select(Rider).where(Rider.id == rid))
    rider = res.scalar_one_or_none()
    if rider is None:
        return {"found": False, "error": f"Rider {rider_id} not found"}

    redis = get_redis()
    alive_ttl = await redis.ttl(f"rider:alive:{rid}")
    geopos = await redis.geopos("riders:geo", str(rid))

    redis_lng = None
    redis_lat = None
    if geopos and geopos[0] is not None:
        redis_lng, redis_lat = float(geopos[0][0]), float(geopos[0][1])

    return {
        "found": True,
        "rider_id": str(rider.id),
        "lat": redis_lat if redis_lat is not None else rider.lat,
        "lng": redis_lng if redis_lng is not None else rider.lng,
        "is_alive_in_redis": alive_ttl > 0,
        "heartbeat_ttl_seconds": max(0, alive_ttl),
        "is_online_db": rider.is_online,
        "active_orders": rider.active_orders,
        "capacity": rider.capacity,
        "last_ping_at": rider.last_ping_at.isoformat() if rider.last_ping_at else None,
    }


async def classify_delay_reason_tool(db: AsyncSession, order_id: str) -> dict[str, Any]:
    """Tool: classify delay cause from live DB & Redis signals."""
    try:
        oid = uuid.UUID(order_id)
    except ValueError:
        return {"found": False, "delay_classification": "ORDER_NOT_FOUND", "reason": "Invalid order UUID"}

    res = await db.execute(select(Order).where(Order.id == oid))
    order = res.scalar_one_or_none()
    if order is None:
        return {"found": False, "delay_classification": "ORDER_NOT_FOUND", "reason": f"Order {order_id} not found"}

    now = datetime.now(timezone.utc)
    redis = get_redis()

    if order.status == OrderStatus.DELIVERED:
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": "COMPLETED",
            "reason": "Order has already been delivered.",
            "evidence": {"delivered_at": order.delivered_at.isoformat() if order.delivered_at else None},
        }

    if order.status == OrderStatus.CANCELLED:
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": "CANCELLED",
            "reason": "Order was cancelled.",
            "evidence": {"status": "CANCELLED"},
        }

    if order.payment_status == PaymentStatus.FAILED:
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": "PAYMENT_FAILED",
            "reason": "Payment failed, so the restaurant cannot accept the order.",
            "evidence": {"payment_status": "FAILED"},
        }

    if order.payment_status == PaymentStatus.PENDING:
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": "PAYMENT_PENDING",
            "reason": "Waiting for payment confirmation webhook before restaurant can accept.",
            "evidence": {"payment_status": "PENDING", "age_seconds": round((now - order.created_at).total_seconds(), 1)},
        }

    if order.status == OrderStatus.PLACED:
        age_s = (now - order.created_at).total_seconds()
        cls = "AWAITING_RESTAURANT_ACCEPTANCE" if age_s > 120 else "ON_TRACK"
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": cls,
            "reason": "Order is paid and awaiting restaurant acceptance.",
            "evidence": {"waiting_seconds": round(age_s, 1)},
        }

    if order.status == OrderStatus.ACCEPTED:
        prep_s = (now - (order.accepted_at or order.created_at)).total_seconds()
        cls = "RESTAURANT_PREP_DELAY" if prep_s > 900 else "PREPARING_ON_TRACK"
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": cls,
            "reason": "Restaurant is preparing the order.",
            "evidence": {"prep_elapsed_seconds": round(prep_s, 1)},
        }

    if order.status == OrderStatus.READY and order.assigned_rider_id is None:
        ready_s = (now - (order.ready_at or order.updated_at)).total_seconds()
        expired_res = await db.execute(
            select(func.count(DispatchOffer.id)).where(
                DispatchOffer.order_id == oid,
                DispatchOffer.status.in_([OfferStatus.EXPIRED, OfferStatus.REJECTED]),
            )
        )
        expired_offers = int(expired_res.scalar() or 0)
        pending_res = await db.execute(
            select(func.count(DispatchOffer.id)).where(
                DispatchOffer.order_id == oid,
                DispatchOffer.status == OfferStatus.PENDING,
                DispatchOffer.expires_at > now,
            )
        )
        pending_offers = int(pending_res.scalar() or 0)
        cls = "NO_RIDER_AVAILABLE" if (expired_offers > 0 or ready_s > 60) else "DISPATCH_SEARCHING"
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": cls,
            "reason": "Order is READY and awaiting rider acceptance.",
            "evidence": {
                "ready_wait_seconds": round(ready_s, 1),
                "pending_offers": pending_offers,
                "expired_or_rejected_offers": expired_offers,
            },
        }

    # Order has an assigned rider (READY or PICKED_UP)
    rider_res = await db.execute(select(Rider).where(Rider.id == order.assigned_rider_id))
    rider = rider_res.scalar_one_or_none()
    alive_ttl = await redis.ttl(f"rider:alive:{order.assigned_rider_id}")

    if alive_ttl <= 0 or rider is None or not rider.is_online:
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": "RIDER_OFFLINE_OR_STALE",
            "reason": "Assigned rider heartbeat has expired or rider is offline.",
            "evidence": {
                "assigned_rider_id": str(order.assigned_rider_id),
                "heartbeat_ttl_seconds": max(0, alive_ttl),
            },
        }

    dist_km = None
    eta_min = None
    if rider.lat is not None and rider.lng is not None:
        dist_km, eta_min = estimate_eta_minutes(
            rider.lat, rider.lng, order.delivery_lat, order.delivery_lng
        )

    if order.status == OrderStatus.READY:
        return {
            "found": True,
            "order_id": str(order.id),
            "delay_classification": "AWAITING_RIDER_PICKUP",
            "reason": "Rider is assigned and heading to pick up the ready order.",
            "evidence": {
                "assigned_rider_id": str(order.assigned_rider_id),
                "distance_to_drop_km": dist_km,
                "eta_minutes": eta_min,
            },
        }

    transit_s = (now - order.updated_at).total_seconds()
    cls = "IN_TRANSIT_TRAFFIC_DELAY" if (eta_min and eta_min > 20) or transit_s > 1800 else "IN_TRANSIT_ON_TRACK"
    return {
        "found": True,
        "order_id": str(order.id),
        "delay_classification": cls,
        "reason": "Order is picked up and in transit to the customer.",
        "evidence": {
            "assigned_rider_id": str(order.assigned_rider_id),
            "distance_km": dist_km,
            "eta_minutes": eta_min,
            "in_transit_seconds": round(transit_s, 1),
        },
    }


async def _execute_tool_call(
    db: AsyncSession,
    name: str,
    args: dict[str, Any],
) -> dict[str, Any]:
    if name == "get_order_status":
        return await get_order_status_tool(db, str(args.get("order_id", "")))
    if name == "get_rider_location":
        return await get_rider_location_tool(db, str(args.get("rider_id", "")))
    if name == "classify_delay_reason":
        return await classify_delay_reason_tool(db, str(args.get("order_id", "")))
    return {"error": f"Unknown tool: {name}"}


async def ask_support_assistant(
    db: AsyncSession,
    question: str,
    order_id: uuid.UUID | None = None,
) -> dict[str, Any]:
    """Run Gemini tool-calling loop with grounded DB/Redis tools (and safe fallback if API key absent)."""
    settings = get_settings()
    tool_calls_executed: list[str] = []
    grounded_data: dict[str, Any] = {}
    delay_classification = "UNKNOWN"

    user_prompt = question
    if order_id is not None:
        user_prompt = f"Order ID: {order_id}\nCustomer question: {question}"

    has_real_key = bool(
        settings.GEMINI_API_KEY
        and settings.GEMINI_API_KEY.strip()
        and settings.GEMINI_API_KEY.strip() != "your_gemini_api_key_here"
    )

    if has_real_key:
        try:
            client = genai.Client(api_key=settings.GEMINI_API_KEY)
            config = types.GenerateContentConfig(
                system_instruction=_SYSTEM_INSTRUCTION,
                tools=[types.Tool(function_declarations=_TOOL_DECLARATIONS)],
                automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
                temperature=0.1,
            )
            contents: list[types.Content] = [
                types.Content(role="user", parts=[types.Part.from_text(text=user_prompt)])
            ]

            final_text = ""
            for _ in range(5):
                response = await client.aio.models.generate_content(
                    model=settings.GEMINI_MODEL,
                    contents=contents,
                    config=config,
                )

                fn_calls = response.function_calls or []
                if response.candidates and response.candidates[0].content:
                    contents.append(response.candidates[0].content)

                if not fn_calls:
                    final_text = response.text or ""
                    break

                response_parts: list[types.Part] = []
                for call in fn_calls:
                    fn_name = call.name or ""
                    fn_args = dict(call.args or {})
                    result = await _execute_tool_call(db, fn_name, fn_args)
                    tool_calls_executed.append(fn_name)
                    grounded_data[fn_name] = result
                    if fn_name == "classify_delay_reason" and "delay_classification" in result:
                        delay_classification = str(result["delay_classification"])
                    response_parts.append(
                        types.Part.from_function_response(name=fn_name, response=result)
                    )

                contents.append(types.Content(role="user", parts=response_parts))

            # Ensure delay_classification is populated whenever order_id is known
            if delay_classification == "UNKNOWN" and order_id is not None:
                delay_res = await classify_delay_reason_tool(db, str(order_id))
                tool_calls_executed.append("classify_delay_reason")
                grounded_data["classify_delay_reason"] = delay_res
                delay_classification = str(delay_res.get("delay_classification", "UNKNOWN"))

            if final_text:
                return {
                    "order_id": order_id,
                    "answer": final_text,
                    "delay_classification": delay_classification,
                    "tool_calls_executed": tool_calls_executed,
                    "grounded_data": grounded_data,
                }
        except Exception as exc:
            logger.warning("Gemini API call failed, falling back to deterministic tool summary: %s", exc)

    # Grounded tool fallback when GEMINI_API_KEY is unset or unavailable
    if order_id is None:
        return {
            "order_id": None,
            "answer": "Please provide an order_id so I can look up live order status and rider tracking.",
            "delay_classification": "ORDER_ID_REQUIRED",
            "tool_calls_executed": tool_calls_executed,
            "grounded_data": grounded_data,
        }

    order_info = await get_order_status_tool(db, str(order_id))
    tool_calls_executed.append("get_order_status")
    grounded_data["get_order_status"] = order_info

    if not order_info.get("found"):
        return {
            "order_id": order_id,
            "answer": f"Order {order_id} was not found in the system.",
            "delay_classification": "ORDER_NOT_FOUND",
            "tool_calls_executed": tool_calls_executed,
            "grounded_data": grounded_data,
        }

    delay_info = await classify_delay_reason_tool(db, str(order_id))
    tool_calls_executed.append("classify_delay_reason")
    grounded_data["classify_delay_reason"] = delay_info
    delay_classification = str(delay_info.get("delay_classification", "UNKNOWN"))

    rider_summary = ""
    assigned_rider_id = order_info.get("assigned_rider_id")
    if assigned_rider_id:
        rider_info = await get_rider_location_tool(db, assigned_rider_id)
        tool_calls_executed.append("get_rider_location")
        grounded_data["get_rider_location"] = rider_info
        if rider_info.get("found"):
            rider_summary = (
                f" Assigned rider {assigned_rider_id} is "
                f"{'online' if rider_info.get('is_alive_in_redis') else 'offline'} "
                f"at ({rider_info.get('lat')}, {rider_info.get('lng')})."
            )

    answer = (
        f"Order {order_id} is currently {order_info['status']} "
        f"(payment: {order_info['payment_status']}). "
        f"Delay status: {delay_classification} — {delay_info.get('reason', '')}"
        f"{rider_summary}"
    )

    return {
        "order_id": order_id,
        "answer": answer.strip(),
        "delay_classification": delay_classification,
        "tool_calls_executed": tool_calls_executed,
        "grounded_data": grounded_data,
    }
