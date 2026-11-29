"""Stable event and recommendation contracts shared by offline code and API."""
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional


@dataclass(frozen=True)
class Event:
    event_id: str
    event_time: datetime
    event_type: str
    user_id: int
    product_id: int
    category_key: Optional[str] = None
    brand_key: Optional[str] = None
    observed_unit_price: Optional[Decimal] = None
    quantity: Optional[int] = None
    price_source: str = "missing"
    quantity_assumed: bool = False
    payment_status: Optional[str] = None
    source_user_session: Optional[str] = None

    def __post_init__(self):
        if self.event_time.tzinfo is None:
            raise ValueError("event_time must be timezone-aware")
        if (not self.event_id or type(self.user_id) is not int or
                type(self.product_id) is not int or
                not 0 < self.user_id <= 2**63 - 1 or
                not 0 < self.product_id <= 2**63 - 1):
            raise ValueError("invalid event identity")
        if self.event_type not in {"view", "cart", "remove_from_cart", "purchase"}:
            raise ValueError("invalid event type")
        if self.observed_unit_price is not None and (
                not self.observed_unit_price.is_finite() or self.observed_unit_price < 0):
            raise ValueError("invalid price")

    @property
    def key(self):
        return (self.event_time.astimezone(timezone.utc), self.event_id)


@dataclass
class Candidate:
    product_id: int
    score: float = 0.0
    sources: set[str] = field(default_factory=set)
    source_ranks: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class Query:
    query_id: str
    user_id: int
    cutoff: datetime
    session_key: str
    trigger_event_id: str
    candidate_ids: tuple[int, ...]
