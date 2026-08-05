"""Pydantic data contracts for ingestion-boundary schema validation."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, ValidationError, field_validator


class EventType(str, Enum):
    PURCHASE = "purchase"
    REFUND = "refund"
    SIGNUP = "signup"
    LOGIN = "login"
    SUPPORT = "support"


class EventRecord(BaseModel):
    """Canonical event contract enforced at the Kafka ingestion boundary."""

    event_id: str = Field(..., min_length=1, description="Business key for MERGE upserts")
    customer_id: str = Field(..., min_length=1)
    event_type: EventType
    amount: float = Field(..., ge=0)
    currency: str = Field(default="SAR", min_length=3, max_length=3)
    channel: str = Field(..., min_length=1)
    event_ts: datetime
    payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("currency")
    @classmethod
    def currency_upper(cls, v: str) -> str:
        return v.upper()

    @field_validator("event_id", "customer_id", "channel")
    @classmethod
    def strip_nonempty(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("must be non-empty")
        return v


def validate_event(raw: dict[str, Any]) -> tuple[EventRecord | None, str | None]:
    """Validate a raw dict against the EventRecord contract.

    Returns (record, None) on success, or (None, rejection_reason) on failure.
    """
    try:
        return EventRecord.model_validate(raw), None
    except ValidationError as exc:
        reasons = []
        for err in exc.errors():
            loc = ".".join(str(x) for x in err.get("loc", ()))
            reasons.append(f"{loc}: {err.get('msg')}")
        return None, "; ".join(reasons) or "schema validation failed"
    except Exception as exc:  # noqa: BLE001
        return None, f"unexpected validation error: {exc}"
