from typing import Literal
from pydantic import BaseModel, ConfigDict, Field


class PurchaseEventMessage(BaseModel):
    event_type: Literal["tickets.purchased"]
    event_id: int = Field(gt=0)
    tickets_count: int = Field(gt=0)
    total_amount: int = Field(ge=0)


class EventPaymentActivityAggregate(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: int = Field(gt=0)
    payments_count: int = Field(gt=0)
    tickets_count: int = Field(gt=0)
    total_amount: int = Field(ge=0)


class PaymentActivityWebSocketPayload(BaseModel):
    type: Literal["payment_activity"] = "payment_activity"
    items: list[EventPaymentActivityAggregate]
