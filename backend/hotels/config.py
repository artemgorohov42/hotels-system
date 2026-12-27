"""Settings of every process, read once from environment variables."""

from typing import Literal

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    instance: str = "local"

    database_url: str = "postgresql://app:app@localhost:5432/app"
    pool_size: int = 8
    pool_timeout_s: float = 2.0
    statement_timeout_ms: int = 5000

    kafka_bootstrap: str = "localhost:9094"
    group_id: str = "local"
    events_topic: str = "stay-events"

    client_origin: str = "http://localhost:8081"
    problem_base: str = "https://hotels.example/problems/"

    # Web
    payment_url: str = "http://localhost:8090"
    payment_timeout_s: float = 12.0
    hold_minutes: int = 15
    session_hours: int = 12
    ws_ticket_seconds: int = 30
    idempotency_hours: int = 24
    drain_seconds: float = 3.0

    # DPC
    api_token: str = "dev-token"
    queue_capacity: int = 50
    workers: int = 4
    execution: Literal["local", "ray"] = "ray"
    in_flight_limit: int = 8
    slow_call_ms: tuple[int, int] = (200, 900)
    ray_address: str = "ray://localhost:10001"
    receiver_url: str = "http://localhost:8000"
    spark_runner_url: str = "http://localhost:8000"
    data_dir: str = "/data"
    watermark_minutes: int = 20

    # Coordination
    etcd_url: str = "http://localhost:2379"
    lease_ttl_s: int = 5
    allocation_pause_ms: int = 100

    # Experiment modes: "off" removes a protection, and only for sandbox room types.
    resource_protection: Literal["on", "off"] = "on"
    fencing: Literal["on", "off"] = "on"

    faults: Literal["on", "off"] = "off"
    fault_dir: str = "/faults"


settings = Settings()
