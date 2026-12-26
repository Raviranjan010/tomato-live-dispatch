from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any
import uuid

from pydantic import BaseModel, ConfigDict, Field, PlainSerializer, model_validator

from app.models import OrderStatus, PaymentStatus, UserRole

JsonDecimal = Annotated[
    Decimal,
    PlainSerializer(lambda v: float(round(v, 2)), return_type=float, when_used="json"),
]


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: Any = None


class ErrorResponse(BaseModel):
    error: ErrorDetail


class Coordinates(BaseModel):
    lat: float = Field(ge=-85.051128, le=85.051128, allow_inf_nan=False)
    lng: float = Field(ge=-180.0, le=180.0, allow_inf_nan=False)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=1, ge=0, le=500)
    restaurants: int = Field(default=1, ge=0, le=200)
    customers: int = Field(default=1, ge=0, le=500)
    near: Coordinates = Field(default_factory=lambda: Coordinates(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRiderOut(BaseModel):
    id: uuid.UUID
    token: str
    capacity: int
    lat: float
    lng: float


class EvalRestaurantOut(BaseModel):
    id: uuid.UUID
    token: str
    name: str
    lat: float
    lng: float


class EvalCustomerOut(BaseModel):
    id: uuid.UUID
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalRestaurantOut]
    customers: list[EvalCustomerOut]


class RegisterRequest(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    email: str = Field(min_length=3, max_length=255)
    password: str = Field(min_length=4, max_length=128)
    role: UserRole = UserRole.customer
    lat: float | None = Field(default=None, ge=-85.051128, le=85.051128, allow_inf_nan=False)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0, allow_inf_nan=False)
    capacity: int = Field(default=2, ge=1, le=20)


class LoginRequest(BaseModel):
    email: str
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user_id: uuid.UUID
    role: UserRole
    name: str


class OrderItemInput(BaseModel):
    name: str = "Item"
    price: Decimal = Field(gt=0, allow_inf_nan=False)
    quantity: int = Field(default=1, ge=1)


class CreateOrderRequest(BaseModel):
    restaurant_id: uuid.UUID
    total: Decimal | None = Field(default=None, gt=0, allow_inf_nan=False)
    items: list[OrderItemInput] | None = None
    delivery_lat: float | None = Field(default=None, ge=-90.0, le=90.0, allow_inf_nan=False)
    delivery_lng: float | None = Field(default=None, ge=-180.0, le=180.0, allow_inf_nan=False)
    delivery: Coordinates | None = None

    @model_validator(mode="after")
    def normalize_fields(self) -> "CreateOrderRequest":
        if self.delivery is not None:
            if self.delivery_lat is None:
                self.delivery_lat = self.delivery.lat
            if self.delivery_lng is None:
                self.delivery_lng = self.delivery.lng

        if self.delivery_lat is None or self.delivery_lng is None:
            raise ValueError("delivery_lat and delivery_lng (or delivery.{lat,lng}) are required")

        if self.total is None:
            if self.items:
                computed = sum((item.price * item.quantity for item in self.items), start=Decimal("0"))
                if computed <= 0:
                    raise ValueError("Order total must be positive")
                self.total = computed
            else:
                raise ValueError("total (or items) is required")
        return self


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    customer_id: uuid.UUID
    restaurant_id: uuid.UUID
    assigned_rider_id: uuid.UUID | None
    status: OrderStatus
    payment_status: PaymentStatus
    total: JsonDecimal
    delivery_lat: float
    delivery_lng: float
    idempotency_key: str
    created_at: datetime
    updated_at: datetime
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    delivered_at: datetime | None = None


class OrderStatusUpdateRequest(BaseModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)


class OrderStatusUpdateResponse(BaseModel):
    id: uuid.UUID
    from_status: OrderStatus
    status: OrderStatus
    payment_status: PaymentStatus
    assigned_rider_id: uuid.UUID | None
    updated_at: datetime


class RiderLocationRequest(BaseModel):
    lat: float = Field(ge=-85.051128, le=85.051128, allow_inf_nan=False)
    lng: float = Field(ge=-180.0, le=180.0, allow_inf_nan=False)


class RiderLocationResponse(BaseModel):
    rider_id: uuid.UUID
    lat: float
    lng: float
    is_online: bool
    last_ping_at: datetime
    published_orders: int


class RiderOfferItem(BaseModel):
    offer_id: uuid.UUID
    order_id: uuid.UUID
    expires_at: datetime


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


class AcceptOfferResponse(BaseModel):
    offer_id: uuid.UUID
    order_id: uuid.UUID
    rider_id: uuid.UUID
    status: str
    active_orders: int


class SupportAskRequest(BaseModel):
    order_id: uuid.UUID | None = None
    question: str = Field(min_length=1, max_length=2000)


class SupportAskResponse(BaseModel):
    order_id: uuid.UUID | None = None
    answer: str
    delay_classification: str
    tool_calls_executed: list[str]
    grounded_data: dict[str, Any]
