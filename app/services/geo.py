import math

EARTH_RADIUS_KM = 6371.0
DEFAULT_RIDER_SPEED_KMH = 25.0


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
