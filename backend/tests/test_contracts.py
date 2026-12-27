"""The hand-written contracts describe exactly the routes and the examples of the code."""

from datetime import date
from pathlib import Path

import pytest
import yaml
from fastapi import FastAPI
from pydantic import BaseModel, ValidationError

from hotels.presentation.dpc.schemas import ChannelBookingCreate, ComputeIn
from hotels.presentation.web.schemas import BookingCreate, BookingUpdate, CloseIn, LoginIn
from hotels.processes import dpc_api, web_api

CONTRACTS = Path("/contracts")


def load(name: str) -> dict:
    return yaml.safe_load((CONTRACTS / f"{name}.openapi.yaml").read_text(encoding="utf-8"))


def operations(contract: dict) -> set[tuple[str, str]]:
    methods = {"get", "post", "patch", "put", "delete"}
    return {(m.upper(), path) for path, item in contract["paths"].items() for m in item if m in methods}


@pytest.mark.parametrize(
    ("name", "app", "elsewhere"),
    [("web", web_api.app, {("GET", "/v1/ws")}), ("dpc", dpc_api.app, set())],  # the gateways serve /v1/ws
)
def test_routes_match(name: str, app: FastAPI, elsewhere: set) -> None:
    assert operations(app.openapi()) == operations(load(name)) - elsewhere


def _examples(name: str, path: str, method: str) -> dict:
    body = load(name)["paths"][path][method]["requestBody"]
    return {key: value["value"] for key, value in body["content"]["application/json"]["examples"].items()}


@pytest.mark.parametrize(
    ("name", "path", "method", "model"),
    [
        ("web", "/v1/auth/login", "post", LoginIn),
        ("web", "/v1/bookings", "post", BookingCreate),
        ("web", "/v1/bookings/{id}", "patch", BookingUpdate),
        ("web", "/v1/room-types/{id}/close", "post", CloseIn),
        ("dpc", "/v1/channel-bookings", "post", ChannelBookingCreate),
        ("dpc", "/v1/compute", "post", ComputeIn),
    ],
)
def test_examples_are_valid(name: str, path: str, method: str, model: type[BaseModel]) -> None:
    for key, example in _examples(name, path, method).items():
        if "request_id" in example:
            example["request_id"] = example["request_id"].replace("{uuid}", "1")
        if key == "forbidden":
            with pytest.raises(ValidationError):
                model.model_validate(example)
        else:
            model.model_validate(example)


def test_close_example_crosses_29_february() -> None:
    example = _examples("dpc", "/v1/channel-bookings", "post")["close"]
    assert date.fromisoformat(example["check_in"]) == date(2028, 2, 29)
