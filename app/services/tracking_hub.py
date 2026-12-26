import asyncio
from datetime import datetime, timezone
import logging

from app.redis_client import get_pubsub_redis

logger = logging.getLogger(__name__)

TRACK_CHANNEL_PATTERN = "order:track:*"


class TrackingHub:
    """Single shared Redis Pub/Sub subscriber per process fanning out to SSE client queues."""

    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue[str]]] = {}
        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        self._last_connected_at: datetime | None = None
        self._last_message_at: datetime | None = None
        self._last_error: str | None = None

    def health_snapshot(self) -> dict:
        """Return Pub/Sub subscriber health and active SSE channel counts."""
        return {
            "running": self._task is not None and not self._task.done(),
            "subscribed_channels": len(self._subscribers),
            "total_clients": sum(len(qset) for qset in self._subscribers.values()),
            "last_connected_at": self._last_connected_at.isoformat() if self._last_connected_at else None,
            "last_message_at": self._last_message_at.isoformat() if self._last_message_at else None,
            "last_error": self._last_error,
        }

    async def start(self) -> None:
        """Start the single background Redis PSUBSCRIBE reader task."""
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._reader_loop(), name="tracking-hub-pubsub")
        logger.info("TrackingHub started shared Redis PSUBSCRIBE (%s)", TRACK_CHANNEL_PATTERN)

    async def stop(self) -> None:
        """Stop the shared Redis subscriber cleanly on shutdown."""
        self._stop_event.set()
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        self._subscribers.clear()
        logger.info("TrackingHub stopped cleanly")

    async def subscribe(self, channel: str) -> asyncio.Queue[str]:
        """Register an in-process queue for `channel`, starting the shared reader if needed."""
        if self._task is None or self._task.done():
            await self.start()
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=100)
        self._subscribers.setdefault(channel, set()).add(queue)
        return queue

    def unsubscribe(self, channel: str, queue: asyncio.Queue[str]) -> None:
        """Unregister an SSE client queue cleanly."""
        listeners = self._subscribers.get(channel)
        if not listeners:
            return
        listeners.discard(queue)
        if not listeners:
            self._subscribers.pop(channel, None)

    def _fan_out(self, channel: str, data: str) -> None:
        listeners = self._subscribers.get(channel)
        if not listeners:
            return
        for queue in list(listeners):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(data)
            except asyncio.QueueFull:
                pass

    async def _reader_loop(self) -> None:
        """Maintain one dedicated Redis pubsub connection for all order:track:* channels."""
        while not self._stop_event.is_set():
            pubsub = None
            try:
                redis = get_pubsub_redis()
                pubsub = redis.pubsub()
                await pubsub.psubscribe(TRACK_CHANNEL_PATTERN)
                self._last_connected_at = datetime.now(timezone.utc)
                self._last_error = None
                while not self._stop_event.is_set():
                    msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if msg is None:
                        continue
                    msg_type = msg.get("type")
                    if msg_type in ("pmessage", "message"):
                        channel = msg.get("channel")
                        data = msg.get("data")
                        if isinstance(channel, str) and isinstance(data, str):
                            self._last_message_at = datetime.now(timezone.utc)
                            self._fan_out(channel, data)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = str(exc)
                logger.warning("TrackingHub Redis pubsub error (reconnecting): %s", exc)
                await asyncio.sleep(0.5)
            finally:
                if pubsub is not None:
                    try:
                        await pubsub.punsubscribe(TRACK_CHANNEL_PATTERN)
                    except Exception:
                        pass
                    try:
                        await pubsub.aclose()
                    except Exception:
                        pass


_tracking_hub: TrackingHub | None = None


def get_tracking_hub() -> TrackingHub:
    """Return process-wide TrackingHub singleton."""
    global _tracking_hub
    if _tracking_hub is None:
        _tracking_hub = TrackingHub()
    return _tracking_hub
