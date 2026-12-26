from fastapi import APIRouter, Depends, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.exceptions import AppException
from app.redis_client import get_redis

router = APIRouter(tags=["health"])


@router.get("/health")
async def health_check(request: Request, db: AsyncSession = Depends(get_db)) -> dict:
    """Liveness and dependency readiness check for PostgreSQL, Redis, and background workers."""
    db_ok = False
    redis_ok = False
    details: dict[str, str] = {}

    try:
        await db.execute(text("SELECT 1"))
        db_ok = True
    except Exception as exc:
        details["database"] = str(exc)

    try:
        redis = get_redis()
        await redis.ping()
        redis_ok = True
    except Exception as exc:
        details["redis"] = str(exc)

    dispatch_manager = getattr(request.app.state, "dispatch_manager", None)
    tracking_hub = getattr(request.app.state, "tracking_hub", None)
    workers = {
        "dispatch": dispatch_manager.health_snapshot() if dispatch_manager is not None else None,
        "tracking_hub": tracking_hub.health_snapshot() if tracking_hub is not None else None,
    }

    if not db_ok or not redis_ok:
        raise AppException(
            503,
            "DEPENDENCY_UNAVAILABLE",
            "Database or Redis health check failed",
            {"database": "ok" if db_ok else "error", "redis": "ok" if redis_ok else "error", **details},
        )

    return {
        "status": "ok",
        "database": "ok",
        "redis": "ok",
        "workers": workers,
    }
