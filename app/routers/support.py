from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import ActorContext, get_current_actor
from app.database import get_db
from app.exceptions import AppException
from app.models import Order, UserRole
from app.schemas import SupportAskRequest, SupportAskResponse
from app.services.ai_support import ask_support_assistant, get_ops_delay_summary

router = APIRouter(prefix="/api/support", tags=["support"])


@router.post("/ask", response_model=SupportAskResponse)
async def support_ask(
    body: SupportAskRequest,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> SupportAskResponse:
    """Answer customer/operator questions using Gemini tool-calling grounded in live DB/Redis."""
    if body.order_id is not None and actor.role != UserRole.admin:
        res = await db.execute(select(Order).where(Order.id == body.order_id))
        order = res.scalar_one_or_none()
        if order is not None:
            owns_order = (
                (actor.role == UserRole.customer and order.customer_id == actor.id)
                or (actor.role == UserRole.restaurant and order.restaurant_id == actor.id)
                or (actor.role == UserRole.rider and order.assigned_rider_id == actor.id)
            )
            if not owns_order:
                raise AppException(403, "FORBIDDEN", "You do not have access to this order")

    result = await ask_support_assistant(
        db=db, question=body.question, order_id=body.order_id, actor=actor
    )
    return SupportAskResponse(**result)


@router.get("/delays")
async def list_active_delays(
    limit: int = Query(default=100, ge=1, le=500),
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> dict:
    """Ops/actor summary of delay classifications across all active non-terminal orders."""
    return await get_ops_delay_summary(db=db, actor=actor, limit=limit)
