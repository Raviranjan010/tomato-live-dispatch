import logging
import time
import uuid

from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import Response

from app.auth import extract_actor_key_from_header
from app.config import get_settings
from app.exceptions import error_payload
from app.redis_client import get_redis

logger = logging.getLogger(__name__)

# Atomic sliding-window counter in Redis ZSET:
# KEYS[1] = bucket key
# ARGV[1] = current timestamp in ms
# ARGV[2] = window start timestamp in ms
# ARGV[3] = window size in seconds (for EXPIRE)
# ARGV[4] = max allowed requests
# ARGV[5] = unique member id
_SLIDING_WINDOW_LUA = """
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, tonumber(ARGV[2]))
local count = redis.call('ZCARD', KEYS[1])
local limit = tonumber(ARGV[4])
if count >= limit then
    local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
    local reset_ms = tonumber(ARGV[1]) + (tonumber(ARGV[3]) * 1000)
    if oldest and #oldest >= 2 then
        reset_ms = tonumber(oldest[2]) + (tonumber(ARGV[3]) * 1000)
    end
    return {0, count, reset_ms}
end
redis.call('ZADD', KEYS[1], tonumber(ARGV[1]), ARGV[5])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]) + 1)
return {1, count + 1, tonumber(ARGV[1]) + (tonumber(ARGV[3]) * 1000)}
"""


class SlidingWindowRateLimitMiddleware(BaseHTTPMiddleware):
    """Redis-backed sliding-window rate limiter emitting X-RateLimit headers."""

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        path = request.url.path
        if not path.startswith("/api/"):
            return await call_next(request)

        settings = get_settings()
        limit = settings.RATE_LIMIT_REQUESTS
        window_seconds = settings.RATE_LIMIT_WINDOW_SECONDS

        actor_key = extract_actor_key_from_header(request.headers.get("authorization"))
        if actor_key is None:
            client_ip = request.client.host if request.client else "unknown"
            actor_key = f"ip:{client_ip}"

        redis_key = f"ratelimit:{actor_key}"
        now_ms = int(time.time() * 1000)
        window_start_ms = now_ms - (window_seconds * 1000)
        member = f"{now_ms}:{uuid.uuid4().hex[:8]}"

        allowed = 1
        current_count = 1
        reset_epoch = int(time.time()) + window_seconds

        try:
            redis = get_redis()
            res = await redis.eval(
                _SLIDING_WINDOW_LUA,
                1,
                redis_key,
                str(now_ms),
                str(window_start_ms),
                str(window_seconds),
                str(limit),
                member,
            )
            allowed = int(res[0])
            current_count = int(res[1])
            reset_epoch = max(int(int(res[2]) / 1000), int(time.time()))
        except Exception as exc:
            logger.warning("Rate limiter Redis check skipped due to error: %s", exc)
            return await call_next(request)

        remaining = max(0, limit - current_count)
        headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(reset_epoch),
        }

        if not allowed:
            retry_after = max(1, reset_epoch - int(time.time()))
            headers["Retry-After"] = str(retry_after)
            return JSONResponse(
                status_code=429,
                content=error_payload(
                    "RATE_LIMIT_EXCEEDED",
                    f"Rate limit of {limit} requests per {window_seconds}s exceeded",
                    {"retry_after_seconds": retry_after},
                ),
                headers=headers,
            )

        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
