"""Parts of request bodies common to both APIs."""

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from ...domain.stay import MAX_NIGHTS

Nights = Annotated[int, Field(ge=1, le=MAX_NIGHTS, strict=True)]


class RequestBody(BaseModel):
    """Unknown fields are refused: a client must not think that `status` or `user_id` was applied."""

    model_config = ConfigDict(extra="forbid")
