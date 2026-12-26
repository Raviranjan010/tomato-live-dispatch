from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
import time
import uuid

import bcrypt
import jwt
from fastapi import Depends, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.database import get_db, get_session_factory
from app.exceptions import AppException
from app.models import User, UserRole

logger = logging.getLogger(__name__)
_bearer_scheme = HTTPBearer(auto_error=False)


def hash_password(password: str, rounds: int = 10) -> str:
    """Hash a plain-text password using bcrypt."""
    salt = bcrypt.gensalt(rounds=rounds)
    return bcrypt.hashpw(password.encode("utf-8"), salt).decode("utf-8")


def verify_password(password: str, password_hash: str) -> bool:
    """Verify a plain-text password against a bcrypt hash."""
    try:
        return bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))
    except ValueError:
        return False


def create_access_token(user_id: uuid.UUID, role: UserRole | str, email: str) -> str:
    """Create a signed HS256 JWT token for the actor."""
    settings = get_settings()
    now = datetime.now(timezone.utc)
    role_val = role.value if isinstance(role, UserRole) else str(role)
    payload = {
        "sub": str(user_id),
        "role": role_val,
        "email": email,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=settings.JWT_EXPIRE_MINUTES)).timestamp()),
    }
    return jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)


def decode_access_token(token: str) -> dict:
    """Decode and validate an HS256 JWT token."""
    settings = get_settings()
    try:
        return jwt.decode(
            token,
            settings.JWT_SECRET,
            algorithms=[settings.JWT_ALGORITHM],
            options={"require": ["sub", "role", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AppException(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except jwt.PyJWTError as exc:
        raise AppException(401, "INVALID_TOKEN", "Invalid authentication token") from exc


@dataclass(slots=True)
class ActorContext:
    """Authenticated caller identity extracted from JWT."""

    id: uuid.UUID
    role: UserRole
    email: str


_ACTOR_CACHE_TTL_SECONDS = 120.0
_ACTOR_CACHE_MAX_SIZE = 5000
_ACTOR_CACHE: dict[uuid.UUID, tuple[float, ActorContext]] = {}


def clear_actor_cache() -> None:
    """Clear the in-process actor verification cache (used in test teardown)."""
    _ACTOR_CACHE.clear()


async def get_current_actor(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
    token_query: str | None = Query(default=None, alias="token"),
    db: AsyncSession = Depends(get_db),
) -> ActorContext:
    """Authenticate caller via Bearer header or ?token= query param (for SSE)."""
    raw_token = credentials.credentials if credentials else token_query
    if not raw_token:
        raise AppException(401, "UNAUTHORIZED", "Missing Bearer authentication token")

    payload = decode_access_token(raw_token)
    try:
        user_id = uuid.UUID(payload["sub"])
        role = UserRole(payload["role"])
    except (KeyError, ValueError) as exc:
        raise AppException(401, "INVALID_TOKEN", "Malformed token claims") from exc

    now_mono = time.monotonic()
    cached = _ACTOR_CACHE.get(user_id)
    if cached is not None and (now_mono - cached[0]) < _ACTOR_CACHE_TTL_SECONDS:
        actor = cached[1]
        request.state.actor_id = str(actor.id)
        return actor

    result = await db.execute(select(User.id, User.role, User.email).where(User.id == user_id))
    row = result.first()
    if row is None:
        _ACTOR_CACHE.pop(user_id, None)
        raise AppException(401, "UNAUTHORIZED", "Authenticated user no longer exists")

    actor = ActorContext(id=row.id, role=row.role, email=row.email)
    if len(_ACTOR_CACHE) >= _ACTOR_CACHE_MAX_SIZE:
        _ACTOR_CACHE.clear()
    _ACTOR_CACHE[user_id] = (now_mono, actor)
    request.state.actor_id = str(actor.id)
    return actor


def extract_actor_key_from_header(auth_header: str | None) -> str | None:
    """Best-effort subject extraction for rate-limit bucketing without DB round-trip."""
    if not auth_header or not auth_header.lower().startswith("bearer "):
        return None
    raw_token = auth_header[7:].strip()
    if not raw_token:
        return None
    settings = get_settings()
    try:
        payload = jwt.decode(
            raw_token,
            settings.JWT_SECRET,
            algorithms=[settings.JWT_ALGORITHM],
            options={"require": ["sub", "role", "exp"]},
        )
        sub = payload.get("sub")
        return f"actor:{sub}" if sub else None
    except jwt.PyJWTError:
        return None


async def ensure_seeded_admin() -> bool:
    """Idempotently seed one admin user from ADMIN_EMAIL and ADMIN_PASSWORD on startup."""
    settings = get_settings()
    email = settings.ADMIN_EMAIL.strip()
    password = settings.ADMIN_PASSWORD
    if not email or not password:
        return False

    factory = get_session_factory()
    async with factory() as db:
        existing = await db.execute(select(User.id).where(User.email == email))
        if existing.scalar_one_or_none() is not None:
            return False

        db.add(
            User(
                id=uuid.uuid4(),
                role=UserRole.admin,
                email=email,
                password_hash=hash_password(password),
                name="Platform Admin",
            )
        )
        try:
            await db.commit()
            logger.info("Seeded admin account for %s", email)
            return True
        except IntegrityError:
            await db.rollback()
            return False
