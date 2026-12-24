from datetime import datetime, timezone
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import (
    ActorContext,
    create_access_token,
    get_current_actor,
    hash_password,
    verify_password,
)
from app.config import get_settings
from app.database import get_db
from app.exceptions import AppException
from app.models import Restaurant, Rider, User, UserRole
from app.redis_client import get_redis
from app.schemas import LoginRequest, RegisterRequest, TokenResponse

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post("/register", response_model=TokenResponse, status_code=201)
async def register(
    body: RegisterRequest,
    db: AsyncSession = Depends(get_db),
) -> TokenResponse:
    """Register a user (customer, restaurant, or rider) and return a JWT."""
    if body.role == UserRole.admin:
        raise AppException(403, "FORBIDDEN", "Admin accounts cannot be self-registered")

    existing = await db.execute(select(User.id).where(User.email == body.email))
    if existing.scalar_one_or_none() is not None:
        raise AppException(409, "EMAIL_ALREADY_EXISTS", f"Email {body.email} is already registered")

    user_id = uuid.uuid4()
    user = User(
        id=user_id,
        role=body.role,
        email=body.email,
        password_hash=hash_password(body.password),
        name=body.name,
    )
    db.add(user)

    if body.role == UserRole.rider:
        lat = body.lat if body.lat is not None else 12.9716
        lng = body.lng if body.lng is not None else 77.5946
        rider = Rider(
            id=user_id,
            capacity=body.capacity,
            active_orders=0,
            is_online=True,
            last_ping_at=datetime.now(timezone.utc),
            lat=lat,
            lng=lng,
        )
        db.add(rider)
        await db.commit()
        settings = get_settings()
        redis = get_redis()
        await redis.geoadd("riders:geo", [lng, lat, str(user_id)])
        await redis.set(f"rider:alive:{user_id}", "1", ex=settings.RIDER_OFFLINE_SECONDS)
    elif body.role == UserRole.restaurant:
        lat = body.lat if body.lat is not None else 12.9716
        lng = body.lng if body.lng is not None else 77.5946
        db.add(Restaurant(id=user_id, name=body.name, lat=lat, lng=lng))
        await db.commit()
    else:
        await db.commit()

    token = create_access_token(user.id, user.role, user.email)
    return TokenResponse(
        access_token=token,
        user_id=user.id,
        role=user.role,
        name=user.name,
    )


@router.post("/login", response_model=TokenResponse)
async def login(
    body: LoginRequest,
    db: AsyncSession = Depends(get_db),
) -> TokenResponse:
    """Authenticate an existing user by email and password."""
    res = await db.execute(select(User).where(User.email == body.email))
    user = res.scalar_one_or_none()
    if user is None or not verify_password(body.password, user.password_hash):
        raise AppException(401, "INVALID_CREDENTIALS", "Invalid email or password")

    token = create_access_token(user.id, user.role, user.email)
    return TokenResponse(
        access_token=token,
        user_id=user.id,
        role=user.role,
        name=user.name,
    )


@router.get("/me")
async def me(actor: ActorContext = Depends(get_current_actor)) -> dict:
    """Return the currently authenticated actor's identity."""
    return {"id": str(actor.id), "role": actor.role.value, "email": actor.email}
