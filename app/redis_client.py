import redis.asyncio as aioredis

from app.config import get_settings

_redis_client: aioredis.Redis | None = None
_blocking_redis_client: aioredis.Redis | None = None
_pubsub_redis_client: aioredis.Redis | None = None


def get_redis() -> aioredis.Redis:
    """Return or lazily initialize the shared async Redis client for fast non-blocking commands."""
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = aioredis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
            max_connections=100,
            socket_connect_timeout=5.0,
            socket_timeout=5.0,
            health_check_interval=30,
            retry_on_timeout=True,
            socket_keepalive=True,
        )
    return _redis_client


def get_blocking_redis() -> aioredis.Redis:
    """Return a dedicated Redis client for blocking BLPOP operations (socket_timeout > blpop timeout)."""
    global _blocking_redis_client
    if _blocking_redis_client is None:
        settings = get_settings()
        _blocking_redis_client = aioredis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
            max_connections=10,
            socket_connect_timeout=5.0,
            socket_timeout=25.0,
            health_check_interval=20,
            socket_keepalive=True,
        )
    return _blocking_redis_client


def get_pubsub_redis() -> aioredis.Redis:
    """Return a dedicated Redis client for long-lived PSUBSCRIBE tracking streams."""
    global _pubsub_redis_client
    if _pubsub_redis_client is None:
        settings = get_settings()
        _pubsub_redis_client = aioredis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
            max_connections=10,
            socket_connect_timeout=5.0,
            socket_timeout=None,
            health_check_interval=20,
            socket_keepalive=True,
        )
    return _pubsub_redis_client


async def close_blocking_redis() -> None:
    """Close only the blocking Redis pool so pending BLPOP sockets tear down immediately."""
    global _blocking_redis_client
    if _blocking_redis_client is not None:
        try:
            await _blocking_redis_client.aclose()
        except Exception:
            pass
        _blocking_redis_client = None


async def close_redis() -> None:
    """Close all shared Redis connection pools cleanly on shutdown."""
    global _redis_client, _blocking_redis_client, _pubsub_redis_client
    for client in (_redis_client, _blocking_redis_client, _pubsub_redis_client):
        if client is not None:
            try:
                await client.aclose()
            except Exception:
                pass
    _redis_client = None
    _blocking_redis_client = None
    _pubsub_redis_client = None
