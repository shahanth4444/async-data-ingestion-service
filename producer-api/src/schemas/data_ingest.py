from pydantic import BaseModel, Field, field_validator
from typing import Any


class DataIngestPayload(BaseModel):
    model_config = {"extra": "allow"}

    user_id: str = Field(..., min_length=1, description="Unique identifier for the user")
    event_type: str = Field(..., min_length=1, description="Type of event being recorded")
    details: dict[str, Any] = Field(default_factory=dict, description="Arbitrary event details")

    @field_validator("user_id")
    @classmethod
    def user_id_must_not_be_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("user_id must not be blank or whitespace")
        return v

    @field_validator("event_type")
    @classmethod
    def event_type_must_not_be_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("event_type must not be blank or whitespace")
        return v


class IngestResponse(BaseModel):
    status: str
    message_id: str
