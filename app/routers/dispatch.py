from datetime import datetime, timedelta, timezone
import json

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import ActorContext, get_current_actor
from app.database import get_db
from app.models import DispatchOffer, OfferStatus, Order, OrderStatus, Rider
from app.redis_client import get_redis

router = APIRouter(prefix="/api/dispatch", tags=["dispatch"])


@router.get("/metrics")
async def dispatch_metrics(
    _actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> dict:
    """Return live dispatch backlog, batched riders, and surge zone state."""
    ready_unassigned = int(
        (
            await db.execute(
                select(func.count(Order.id)).where(
                    Order.status == OrderStatus.READY,
                    Order.assigned_rider_id.is_(None),
                )
            )
        ).scalar()
        or 0
    )
    escalated_cutoff = datetime.now(timezone.utc) - timedelta(minutes=30)
    escalated_unassigned = int(
        (
            await db.execute(
                select(func.count(Order.id)).where(
                    Order.status == OrderStatus.READY,
                    Order.assigned_rider_id.is_(None),
                    func.coalesce(Order.ready_at, Order.updated_at) <= escalated_cutoff,
                )
            )
        ).scalar()
        or 0
    )
    batched_riders = int(
        (
            await db.execute(
                select(func.count(Rider.id)).where(
                    Rider.active_orders >= 2,
                )
            )
        ).scalar()
        or 0
    )
    pending_offers = int(
        (
            await db.execute(
                select(func.count(DispatchOffer.id)).where(
                    DispatchOffer.status == OfferStatus.PENDING
                )
            )
        ).scalar()
        or 0
    )

    redis = get_redis()
    surge_zones = []
    async for key in redis.scan_iter(match="dispatch:surge:*", count=50):
        raw = await redis.get(key)
        if raw:
            try:
                surge_zones.append({"zone": key.replace("dispatch:surge:", ""), **json.loads(raw)})
            except json.JSONDecodeError:
                pass

    return {
        "ready_unassigned": ready_unassigned,
        "escalated_unassigned": escalated_unassigned,
        "pending_offers": pending_offers,
        "batched_riders": batched_riders,
        "surge_zones": surge_zones,
    }
