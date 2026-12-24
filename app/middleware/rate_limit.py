import json
import logging
import time
import uuid

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.auth import extract_actor_key_from_header
from app.config import get_settings
from app.exceptions import error_payload
from app.redis_client import get_redis

logger = logging.getLogger(__name__)

# Atomic sliding-window counter in Redis ZSET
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


class SlidingWindowRateLimitMiddleware:
    """Pure ASGI Redis sliding-window rate limiter emitting X-RateLimit headers without buffering SSE."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        if not path.startswith("/api/"):
            await self.app(scope, receive, send)
            return

        settings = get_settings()
        limit = settings.RATE_LIMIT_REQUESTS
        window_seconds = settings.RATE_LIMIT_WINDOW_SECONDS

        raw_headers = dict(scope.get("headers", []))
        auth_bytes = raw_headers.get(b"authorization")
        auth_header = auth_bytes.decode("latin-1") if auth_bytes else None

        actor_key = extract_actor_key_from_header(auth_header)
        if actor_key is None:
            client = scope.get("client")
            client_ip = client[0] if client else "unknown"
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
            await self.app(scope, receive, send)
            return

        remaining = max(0, limit - current_count)
        rate_headers: list[tuple[bytes, bytes]] = [
            (b"x-ratelimit-limit", str(limit).encode("ascii")),
            (b"x-ratelimit-remaining", str(remaining).encode("ascii")),
            (b"x-ratelimit-reset", str(reset_epoch).encode("ascii")),
        ]

        if not allowed:
            retry_after = max(1, reset_epoch - int(time.time()))
            body = json.dumps(
                error_payload(
                    "RATE_LIMIT_EXCEEDED",
                    f"Rate limit of {limit} requests per {window_seconds}s exceeded",
                    {"retry_after_seconds": retry_after},
                )
            ).encode("utf-8")
            resp_headers = rate_headers + [
                (b"retry-after", str(retry_after).encode("ascii")),
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
            ]
            await send({"type": "http.response.start", "status": 429, "headers": resp_headers})
            await send({"type": "http.response.body", "body": body})
            return

        async def send_with_rate_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.extend(rate_headers)
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_rate_headers)
