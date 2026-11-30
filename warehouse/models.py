from datetime import datetime, timezone
from enum import StrEnum
from typing import Annotated
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator
from pydantic import model_validator


class Kind(StrEnum):
    PRODUCT_RECEIVED = "PRODUCT_RECEIVED"
    PRODUCT_SHIPPED = "PRODUCT_SHIPPED"
    PRODUCT_MOVED = "PRODUCT_MOVED"
    PRODUCT_RESERVED = "PRODUCT_RESERVED"
    PRODUCT_RELEASED = "PRODUCT_RELEASED"
    INVENTORY_COUNTED = "INVENTORY_COUNTED"
    ORDER_CREATED = "ORDER_CREATED"
    ORDER_COMPLETED = "ORDER_COMPLETED"


Identifier = Annotated[str, StringConstraints(min_length=1, max_length=80, pattern=r"^[A-Za-z0-9_.-]+$")]
Quantity = Annotated[int, Field(strict=True, ge=1, le=2_147_483_647)]
Count = Annotated[int, Field(strict=True, ge=0, le=2_147_483_647)]


class Item(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: Identifier
    zone_id: Identifier
    quantity: Quantity


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID = Field(default_factory=uuid4)
    event_type: Kind
    timestamp: AwareDatetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    product_id: Identifier | None = None
    zone_id: Identifier | None = None
    from_zone_id: Identifier | None = None
    to_zone_id: Identifier | None = None
    quantity: Quantity | None = None
    counted_quantity: Count | None = None
    order_id: Identifier | None = None
    items: list[Item] = Field(default_factory=list, max_length=12)
    supplier_id: Identifier | None = None

    @field_validator("timestamp", mode="after")
    @classmethod
    def normalize_timestamp(cls, value):
        return value.astimezone(timezone.utc).replace(microsecond=value.microsecond // 1000 * 1000)

    @model_validator(mode="after")
    def business_fields(self):
        required = {
            Kind.PRODUCT_MOVED: {"product_id", "from_zone_id", "to_zone_id", "quantity"},
            Kind.INVENTORY_COUNTED: {"product_id", "zone_id", "counted_quantity"},
            Kind.ORDER_CREATED: {"order_id", "items"},
            Kind.ORDER_COMPLETED: {"order_id"},
        }.get(self.event_type, {"product_id", "zone_id", "quantity"})
        supplied = {name for name in (
            "product_id", "zone_id", "from_zone_id", "to_zone_id",
            "quantity", "counted_quantity", "order_id", "supplier_id",
        ) if getattr(self, name) is not None}
        if self.items:
            supplied.add("items")
        if missing := required - supplied:
            raise ValueError(f"Missing fields: {', '.join(sorted(missing))}")
        optional = {"supplier_id"} if self.event_type == Kind.PRODUCT_RECEIVED else set()
        if unexpected := supplied - required - optional:
            raise ValueError(f"Unexpected fields: {', '.join(sorted(unexpected))}")
        if self.event_type == Kind.PRODUCT_MOVED and self.from_zone_id == self.to_zone_id:
            raise ValueError("Source and destination must differ")
        return self
