from datetime import datetime, timezone
import math
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from app.models import Order, Restaurant, Rider

EARTH_RADIUS_KM = 6371.0
DEFAULT_RIDER_SPEED_KMH = 25.0
DEFAULT_PREP_MINUTES = 10.0


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Calculate great-circle Haversine distance in kilometers between two coordinates."""
    lat1_r = math.radians(lat1)
    lng1_r = math.radians(lng1)
    lat2_r = math.radians(lat2)
    lng2_r = math.radians(lng2)

    dlat = lat2_r - lat1_r
    dlng = lng2_r - lng1_r

    a = math.sin(dlat / 2) ** 2 + math.cos(lat1_r) * math.cos(lat2_r) * math.sin(dlng / 2) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return EARTH_RADIUS_KM * c


def estimate_eta_minutes(
    lat1: float,
    lng1: float,
    lat2: float,
    lng2: float,
    speed_kmh: float = DEFAULT_RIDER_SPEED_KMH,
) -> tuple[float, float]:
    """Return (distance_km, eta_minutes) rounded to 2 and 1 decimal places."""
    dist_km = haversine_km(lat1, lng1, lat2, lng2)
    eta_min = max(1.0, (dist_km / max(speed_kmh, 1.0)) * 60.0) if dist_km > 0.05 else 0.5
    return round(dist_km, 2), round(eta_min, 1)


def compute_order_eta(
    order: "Order",
    rider: "Rider | None",
    restaurant: "Restaurant | None",
    speed_kmh: float = DEFAULT_RIDER_SPEED_KMH,
) -> tuple[float | None, float | None]:
    """Compute remaining (distance_km, eta_minutes) routing via restaurant before PICKED_UP."""
    from app.models import OrderStatus

    if order.status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        return 0.0, 0.0

    if rider is None or rider.lat is None or rider.lng is None:
        return None, None

    if order.status == OrderStatus.PICKED_UP:
        return estimate_eta_minutes(
            rider.lat, rider.lng, order.delivery_lat, order.delivery_lng, speed_kmh=speed_kmh
        )

    # Before PICKED_UP: rider -> restaurant -> customer + remaining prep time
    if restaurant is not None:
        leg1 = haversine_km(rider.lat, rider.lng, restaurant.lat, restaurant.lng)
        leg2 = haversine_km(restaurant.lat, restaurant.lng, order.delivery_lat, order.delivery_lng)
        total_km = leg1 + leg2
    else:
        total_km = haversine_km(rider.lat, rider.lng, order.delivery_lat, order.delivery_lng)

    travel_min = max(1.0, (total_km / max(speed_kmh, 1.0)) * 60.0) if total_km > 0.05 else 0.5

    prep_remaining_min = 0.0
    if order.status in (OrderStatus.PLACED, OrderStatus.ACCEPTED):
        ref_ts = order.accepted_at or order.created_at
        if ref_ts is not None:
            elapsed_min = max(0.0, (datetime.now(timezone.utc) - ref_ts).total_seconds() / 60.0)
            prep_remaining_min = max(0.0, DEFAULT_PREP_MINUTES - elapsed_min)
        else:
            prep_remaining_min = DEFAULT_PREP_MINUTES

    return round(total_km, 2), round(travel_min + prep_remaining_min, 1)
