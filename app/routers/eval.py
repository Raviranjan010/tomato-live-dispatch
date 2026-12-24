from datetime import datetime, timezone
import math
import random
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import create_access_token, hash_password
from app.config import get_settings
from app.database import get_db
from app.exceptions import AppException
from app.models import Restaurant, Rider, User, UserRole
from app.redis_client import get_redis
from app.schemas import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalCustomerOut,
    EvalRestaurantOut,
    EvalRiderOut,
)

router = APIRouter(prefix="/api/eval", tags=["eval"])


def _jitter_coords(lat: float, lng: float, max_km: float = 1.2) -> tuple[float, float]:
    """Generate random coordinates within max_km of (lat, lng)."""
    radius_deg = max_km / 111.0
    r = radius_deg * math.sqrt(random.random())
    theta = random.uniform(0, 2 * math.pi)
    dlat = r * math.cos(theta)
    dlng = (r * math.sin(theta)) / max(math.cos(math.radians(lat)), 0.1)
    return round(lat + dlat, 6), round(lng + dlng, 6)


@router.post("/actors", response_model=EvalActorsResponse)
async def seed_eval_actors(
    body: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    """Seed test riders, restaurants, and customers near target coordinates (eval hook)."""
    settings = get_settings()
    if not settings.ENABLE_EVAL_HOOKS:
        raise AppException(403, "EVAL_HOOKS_DISABLED", "Evaluation hooks are disabled")

    batch_tag = uuid.uuid4().hex[:8]
    shared_pw_hash = hash_password("eval-pass-123", rounds=4)
    now = datetime.now(timezone.utc)

    riders_out: list[EvalRiderOut] = []
    restaurants_out: list[EvalRestaurantOut] = []
    customers_out: list[EvalCustomerOut] = []

    geo_entries: list[float | str] = []
    alive_ids: list[str] = []

    for i in range(body.riders):
        uid = uuid.uuid4()
        email = f"rider-{batch_tag}-{i}@eval.tomatolive.local"
        r_lat, r_lng = _jitter_coords(body.near.lat, body.near.lng, max_km=1.5)
        db.add(
            User(
                id=uid,
                role=UserRole.rider,
                email=email,
                password_hash=shared_pw_hash,
                name=f"Eval Rider {i + 1}",
            )
        )
        db.add(
            Rider(
                id=uid,
                capacity=body.rider_capacity,
                active_orders=0,
                is_online=True,
                last_ping_at=now,
                lat=r_lat,
                lng=r_lng,
            )
        )
        token = create_access_token(uid, UserRole.rider, email)
        riders_out.append(
            EvalRiderOut(
                id=uid,
                token=token,
                capacity=body.rider_capacity,
                lat=r_lat,
                lng=r_lng,
            )
        )
        geo_entries.extend([r_lng, r_lat, str(uid)])
        alive_ids.append(str(uid))

    for i in range(body.restaurants):
        uid = uuid.uuid4()
        email = f"restaurant-{batch_tag}-{i}@eval.tomatolive.local"
        rest_lat, rest_lng = _jitter_coords(body.near.lat, body.near.lng, max_km=0.8)
        rest_name = f"Eval Kitchen {i + 1}"
        db.add(
            User(
                id=uid,
                role=UserRole.restaurant,
                email=email,
                password_hash=shared_pw_hash,
                name=rest_name,
            )
        )
        db.add(
            Restaurant(
                id=uid,
                name=rest_name,
                lat=rest_lat,
                lng=rest_lng,
            )
        )
        token = create_access_token(uid, UserRole.restaurant, email)
        restaurants_out.append(
            EvalRestaurantOut(
                id=uid,
                token=token,
                name=rest_name,
                lat=rest_lat,
                lng=rest_lng,
            )
        )

    for i in range(body.customers):
        uid = uuid.uuid4()
        email = f"customer-{batch_tag}-{i}@eval.tomatolive.local"
        db.add(
            User(
                id=uid,
                role=UserRole.customer,
                email=email,
                password_hash=shared_pw_hash,
                name=f"Eval Customer {i + 1}",
            )
        )
        token = create_access_token(uid, UserRole.customer, email)
        customers_out.append(EvalCustomerOut(id=uid, token=token))

    await db.commit()

    if geo_entries:
        redis = get_redis()
        await redis.geoadd("riders:geo", geo_entries)
        pipe = redis.pipeline()
        for rid in alive_ids:
            pipe.set(f"rider:alive:{rid}", "1", ex=settings.RIDER_OFFLINE_SECONDS)
        await pipe.execute()

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
