from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import hmac
import json
import time
import uuid

from fastapi import APIRouter, Depends, Request
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.database import get_db
from app.exceptions import AppException
from app.models import Order, OrderEvent, PaymentStatus, Restaurant, Rider, WebhookEvent
from app.redis_client import get_redis
from app.services.state_machine import publish_order_tracking_event

router = APIRouter(prefix="/api/payments", tags=["payments"])

MAX_WEBHOOK_AGE_SECONDS = 300


def _parse_signature_header(header_value: str | None) -> tuple[int, str]:
    """Parse X-Signature header in format: t=<unix>,v1=<hex>."""
    if not header_value:
        raise AppException(401, "MISSING_SIGNATURE", "Missing X-Signature header")

    parts: dict[str, str] = {}
    for segment in header_value.split(","):
        if "=" not in segment:
            continue
        k, v = segment.strip().split("=", 1)
        parts[k.strip()] = v.strip()

    if "t" not in parts or "v1" not in parts:
        raise AppException(401, "INVALID_SIGNATURE", "Malformed X-Signature header")

    try:
        timestamp = int(parts["t"])
    except ValueError as exc:
        raise AppException(401, "INVALID_SIGNATURE", "Invalid signature timestamp") from exc

    return timestamp, parts["v1"]


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict:
    """Verify HMAC-SHA256 webhook signature, enforce replay & idempotency, and update payment_status."""
    raw_body = await request.body()
    sig_header = request.headers.get("X-Signature")
    timestamp, provided_sig = _parse_signature_header(sig_header)

    now_ts = int(time.time())
    if now_ts - timestamp > MAX_WEBHOOK_AGE_SECONDS or timestamp - now_ts > MAX_WEBHOOK_AGE_SECONDS:
        raise AppException(401, "WEBHOOK_TIMESTAMP_EXPIRED", "Webhook signature timestamp is outside the 300s window")

    settings = get_settings()
    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(
        settings.PAYMENT_WEBHOOK_SECRET.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(provided_sig.lower(), expected_sig.lower()):
        raise AppException(401, "INVALID_SIGNATURE", "Webhook HMAC signature verification failed")

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppException(400, "INVALID_PAYLOAD", "Webhook body must be valid JSON") from exc

    event_id = payload.get("id")
    event_type = payload.get("type") or payload.get("event_type")
    if not event_id or not event_type:
        raise AppException(400, "INVALID_PAYLOAD", "Webhook payload requires 'id' and 'type'")

    # Extract order_id from payload.data.order_id or top-level order_id
    data_obj = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    raw_order_id = data_obj.get("order_id") or payload.get("order_id")

    insert_stmt = (
        pg_insert(WebhookEvent)
        .values(
            id=str(event_id),
            event_type=str(event_type),
            payload=payload,
            processed_at=datetime.now(timezone.utc),
        )
        .on_conflict_do_nothing(index_elements=["id"])
        .returning(WebhookEvent.id)
    )
    inserted = (await db.execute(insert_stmt)).scalar_one_or_none()
    if inserted is None:
        await db.rollback()
        return {"status": "already_processed", "event_id": str(event_id)}

    order_uuid: uuid.UUID | None = None
    updated_payment_status: str | None = None
    order: Order | None = None

    if event_type in ("payment.succeeded", "payment.failed"):
        if not raw_order_id:
            await db.rollback()
            raise AppException(400, "MISSING_ORDER_ID", "Payment event missing order_id")
        try:
            order_uuid = uuid.UUID(str(raw_order_id))
        except ValueError as exc:
            await db.rollback()
            raise AppException(400, "INVALID_ORDER_ID", "Invalid order_id UUID") from exc

        order_res = await db.execute(select(Order).where(Order.id == order_uuid).with_for_update())
        order = order_res.scalar_one_or_none()
        if order is None:
            await db.rollback()
            raise AppException(404, "ORDER_NOT_FOUND", f"Order {order_uuid} not found")

        if event_type == "payment.succeeded":
            raw_amount = data_obj.get("amount") if "amount" in data_obj else payload.get("amount")
            if raw_amount is not None:
                if isinstance(raw_amount, bool):
                    await db.rollback()
                    raise AppException(400, "INVALID_AMOUNT", "Invalid payment amount")
                try:
                    paid_amount = Decimal(str(raw_amount))
                except InvalidOperation as exc:
                    await db.rollback()
                    raise AppException(400, "INVALID_AMOUNT", "Invalid payment amount") from exc
                if not paid_amount.is_finite() or paid_amount <= 0:
                    await db.rollback()
                    raise AppException(400, "INVALID_AMOUNT", "Payment amount must be positive and finite")
                expected_total = order.total
                if paid_amount < expected_total:
                    await db.rollback()
                    raise AppException(
                        400,
                        "PAYMENT_AMOUNT_MISMATCH",
                        f"Paid amount {paid_amount} is less than order total {expected_total}",
                    )

            order.payment_status = PaymentStatus.PAID
            order.updated_at = datetime.now(timezone.utc)
            updated_payment_status = PaymentStatus.PAID.value
            reason = f"Webhook {event_type} ({event_id})"
        else:
            # Never downgrade an already PAID order on a late payment.failed webhook
            if order.payment_status == PaymentStatus.PAID:
                updated_payment_status = PaymentStatus.PAID.value
                reason = f"Ignored late {event_type} ({event_id}) on PAID order"
            else:
                order.payment_status = PaymentStatus.FAILED
                order.updated_at = datetime.now(timezone.utc)
                updated_payment_status = PaymentStatus.FAILED.value
                reason = f"Webhook {event_type} ({event_id})"

        db.add(
            OrderEvent(
                order_id=order.id,
                from_status=order.status.value,
                to_status=order.status.value,
                actor_id=None,
                reason=reason,
            )
        )

    await db.commit()

    if order is not None:
        rider: Rider | None = None
        if order.assigned_rider_id is not None:
            r_res = await db.execute(select(Rider).where(Rider.id == order.assigned_rider_id))
            rider = r_res.scalar_one_or_none()
        rest_res = await db.execute(select(Restaurant).where(Restaurant.id == order.restaurant_id))
        restaurant = rest_res.scalar_one_or_none()
        redis = get_redis()
        await publish_order_tracking_event(
            redis, order, rider, event_type=event_type, restaurant=restaurant
        )

    return {
        "status": "processed",
        "event_id": str(event_id),
        "order_id": str(order_uuid) if order_uuid else None,
        "payment_status": updated_payment_status,
    }
