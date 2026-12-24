from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.database import dispose_engine, get_engine
from app.exceptions import register_exception_handlers
from app.middleware.rate_limit import SlidingWindowRateLimitMiddleware
from app.redis_client import close_redis, get_redis
from app.routers import auth, eval as eval_router, health, orders, payments, riders, support
from app.services.dispatch_worker import DispatchManager

STATIC_DIR = Path(__file__).resolve().parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage DB engine, Redis pool, and background dispatch worker + reaper."""
    get_engine()
    get_redis()
    dispatch_manager = DispatchManager()
    app.state.dispatch_manager = dispatch_manager
    await dispatch_manager.start()
    try:
        yield
    finally:
        await dispatch_manager.stop()
        await close_redis()
        await dispose_engine()


def create_app() -> FastAPI:
    """Create and configure the Tomato Live FastAPI application."""
    app = FastAPI(
        title="Tomato Live Dispatch & Tracking API",
        version="1.0.0",
        description="Production-grade order dispatch, atomic offer acceptance, SSE live tracking, and Gemini AI support.",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )

    register_exception_handlers(app)
    app.add_middleware(SlidingWindowRateLimitMiddleware)

    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(eval_router.router)
    app.include_router(orders.router)
    app.include_router(payments.router)
    app.include_router(riders.router)
    app.include_router(support.router)

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def dashboard() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    return app


app = create_app()
