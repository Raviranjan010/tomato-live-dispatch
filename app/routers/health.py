from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.redis_client import get_redis

router = APIRouter(tags=["health"])


@router.get("/health")
async def health_check(db: AsyncSession = Depends(get_db)) -> dict:
    """Liveness and dependency readiness check for PostgreSQL and Redis."""
    await db.execute(text("SELECT 1"))
    redis = get_redis()
    await redis.ping()
    return {"status": "ok", "database": "ok", "redis": "ok"}
