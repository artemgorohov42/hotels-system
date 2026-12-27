"""Request and response bodies of contracts/dpc.openapi.yaml."""

from datetime import date, datetime
from typing import Any, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator


class RequestBody(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ChannelBookingCreate(RequestBody):
    request_id: str = Field(pattern=r"^[A-Za-z0-9._:-]{1,100}$")
    room_type_id: str = Field(max_length=100)
    check_in: date
    nights: int = Field(ge=1, le=30, strict=True)


class TimingOut(BaseModel):
    queue_wait_ms: float | None
    processing_ms: float | None
    delivery_wait_ms: float | None


class ChannelBookingOut(BaseModel):
    id: str
    state: Literal["queued", "processing", "done", "rejected", "failed"]
    reason: str | None = None
    booking_id: UUID | None = None
    timing: TimingOut | None = None


class EffectOut(BaseModel):
    request_id: str
    decision: Literal["confirmed", "rejected"]
    reason: str | None
    booking_id: UUID | None


class RoomNightOut(BaseModel):
    id: str
    room_type_id: str
    night: date
    rooms: int
    available: int
    booked: int
    closed: bool
    invariant_ok: bool


class ComputeIn(RequestBody):
    a: float = Field(ge=-1e6, le=1e6)
    b: float = Field(ge=-1e6, le=1e6)
    n: int = Field(ge=1, le=100_000_000)
    workers: int = Field(ge=1, le=8)
    method: Literal["midpoint", "trapezoid", "simpson"] = "midpoint"
    order: Literal["forward", "backward"] = "forward"
    mode: Literal["local", "lock", "none"] = "local"
    start_method: Literal["forkserver", "spawn"] = "forkserver"

    @model_validator(mode="after")
    def check_interval(self) -> Self:
        if self.a >= self.b:
            raise ValueError("a must be less than b")
        return self


class ComputeOut(ComputeIn):
    value: float
    reference: float
    error: float
    relative_error: float
    error_bound: float
    wall_s: float


class ReportRefreshIn(RequestBody):
    dataset: Literal["small", "large"] = "small"
    broadcast: bool = Field(default=True, description="false: sort-merge join, the skew is visible")
    skew_join: bool = Field(default=True, description="AQE splits skewed partitions of the join")


class JobOut(BaseModel):
    run: str
    state: Literal["running", "done", "failed"]
    started: float
    seconds: float | None = None
    exit_code: int | None = None
    log: list[str] | None = None


class ReportRow(BaseModel):
    hotel_id: str
    month: str
    room_nights: int
    revenue_minor: int
    avg_price_minor: float
    occupancy: float


class ReportOut(BaseModel):
    job: JobOut | None
    dataset: str | None
    run: str | None
    rows: list[ReportRow]


class ReferenceOut(BaseModel):
    dataset: str
    rows: list[ReportRow]


class WindowOut(BaseModel):
    hotel_id: str
    window_start: datetime
    window_end: datetime
    check_ins: int


class StreamWindowOut(WindowOut):
    batch_id: int
    written_at: datetime


class PanelOut(BaseModel):
    windows: list[StreamWindowOut]


class BatchPanelOut(BaseModel):
    windows: list[WindowOut]


class CoordinatorOut(BaseModel):
    owner: str | None
    generation: int | None


class GenerationIn(RequestBody):
    owner: str = Field(max_length=100)
    generation: int = Field(gt=0)


class AssignmentIn(GenerationIn):
    booking_id: UUID
    room_id: str


class WaitingBooking(BaseModel):
    booking_id: UUID
    room_type_id: str
    check_in: date
    nights: int
    free_rooms: list[str]


class WaitingOut(BaseModel):
    items: list[WaitingBooking]


class HistoryRow(BaseModel):
    id: int
    role: str
    operation: Literal["register", "assign"]
    owner: str
    generation: int
    booking_id: UUID | None
    room_id: str | None
    accepted: bool
    reason: str | None
    at: datetime


class HistoryOut(BaseModel):
    items: list[HistoryRow]


class HistoryCheckOut(BaseModel):
    ok: bool
    double_occupancy: list[dict[str, Any]]
    stale_writes: list[dict[str, Any]]
