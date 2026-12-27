"""Request and response bodies of contracts/web.openapi.yaml."""

from datetime import date, datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, computed_field

GuestName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]


class RequestBody(BaseModel):
    """Unknown fields are refused: a client must not think that `status` or `user_id` was applied."""

    model_config = ConfigDict(extra="forbid")


class LoginIn(RequestBody):
    login: str = Field(max_length=100)
    password: str = Field(max_length=200)


class TokenOut(BaseModel):
    access_token: str
    token_type: Literal["Bearer"] = "Bearer"
    expires_at: datetime


class MeOut(BaseModel):
    id: str
    name: str
    role: Literal["user", "staff"]


class RoomTypeOut(BaseModel):
    id: str
    name: str
    rooms: int


class PackageOut(BaseModel):
    id: str
    name: str
    price_minor: int
    per_night: bool


class HotelOut(BaseModel):
    id: str
    name: str
    tz: str
    currency: str
    room_types: list[RoomTypeOut]
    packages: list[PackageOut]


class HotelsOut(BaseModel):
    items: list[HotelOut]


class NightOut(BaseModel):
    night: date
    available: int
    price_minor: int
    closed: bool


class AvailabilityOut(BaseModel):
    room_type_id: str
    currency: str
    nights: list[NightOut]


class CloseIn(RequestBody):
    first_night: date = Field(alias="from")
    end: date = Field(alias="to", description="Not included")
    reason: str = Field(default="Ремонт", max_length=200)


class CloseOut(BaseModel):
    room_type_id: str
    closed_nights: int
    notified_bookings: int


class BookingCreate(RequestBody):
    room_type_id: str = Field(max_length=100)
    check_in: date
    nights: int = Field(ge=1, le=30, strict=True)
    guest_name: GuestName | None = None
    packages: list[str] = Field(default=[], max_length=10)


class BookingUpdate(RequestBody):
    guest_name: GuestName


class PackageLineOut(BaseModel):
    id: str
    name: str
    price_minor: int
    quantity: int


class BookingOut(BaseModel):
    id: UUID
    room_type_id: str
    check_in: date
    nights: int
    guest_name: str | None
    total_minor: int
    prepayment_minor: int
    currency: str
    status: Literal["held", "confirmed", "expired", "cancelled"]
    version: int
    created_at: datetime
    expires_at: datetime | None
    packages: list[PackageLineOut]

    @computed_field
    @property
    def packages_total_minor(self) -> int:
        """Paid at the hotel, therefore apart from `total_minor` that version N clients read."""
        return sum(line.price_minor * line.quantity for line in self.packages)


class BookingPage(BaseModel):
    items: list[BookingOut]
    next_cursor: str | None


class OperationOut(BaseModel):
    id: UUID
    kind: str
    booking_id: UUID
    amount_minor: int
    currency: str
    status: Literal["pending", "running", "succeeded", "failed"]
    version: int
    result: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime


class NotificationOut(BaseModel):
    id: UUID
    position: int
    kind: str
    payload: dict[str, Any]
    created_at: datetime


class NotificationsOut(BaseModel):
    items: list[NotificationOut]


class HeadOut(BaseModel):
    position: int


class TicketOut(BaseModel):
    ticket: str
    expires_at: datetime
