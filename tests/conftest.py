from collections.abc import AsyncGenerator
import os

from httpx import ASGITransport, AsyncClient
import pytest
import pytest_asyncio
from sqlalchemy import text

# Ensure test environment defaults before importing app modules
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://postgres:postgres@127.0.0.1:5432/tomato_live_test")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:6379/15")
os.environ.setdefault("JWT_SECRET", "test_session_jwt_secret_fixed_for_pytest")
os.environ.setdefault("ENABLE_EVAL_HOOKS", "true")
os.environ.setdefault("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
os.environ.setdefault("RATE_LIMIT_REQUESTS", "5000")

from app.auth import clear_actor_cache
from app.config import get_settings
from app.database import Base, dispose_engine, get_engine, get_session_factory
from app.main import create_app
from app.redis_client import close_redis, get_redis
from app.services.dispatch_worker import DispatchManager
from app.services.tracking_hub import get_tracking_hub


@pytest_asyncio.fixture(scope="session", autouse=True)
async def prepare_test_database() -> AsyncGenerator[None, None]:
    """Create schema in test PostgreSQL DB once per session and drop on exit."""
    get_settings.cache_clear()
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await dispose_engine()


@pytest_asyncio.fixture(autouse=True)
async def clean_state() -> AsyncGenerator[None, None]:
    """Truncate tables and flush test Redis DB between tests."""
    factory = get_session_factory()
    async with factory() as session:
        await session.execute(
            text(
                "TRUNCATE TABLE order_events, webhook_events, dispatch_offers, orders, riders, restaurants, users CASCADE"
            )
        )
        await session.commit()

    redis = get_redis()
    await redis.flushdb()
    clear_actor_cache()
    yield
    clear_actor_cache()
    await redis.flushdb()
    await close_redis()


@pytest_asyncio.fixture
async def client() -> AsyncGenerator[AsyncClient, None]:
    """Yield an async HTTP client wired to the FastAPI app and dispatch manager."""
    app = create_app()
    tracking_hub = get_tracking_hub()
    app.state.tracking_hub = tracking_hub
    await tracking_hub.start()

    dispatch_manager = DispatchManager()
    app.state.dispatch_manager = dispatch_manager
    await dispatch_manager.start()
    try:
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://testserver") as ac:
            yield ac
    finally:
        await dispatch_manager.stop()
        await tracking_hub.stop()
        await close_redis()
