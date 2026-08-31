from datetime import datetime
from uuid import UUID

from sqlalchemy import BigInteger, DateTime, func
from sqlalchemy.orm import Mapped, mapped_column

from app.database.db import Base


class EventPaymentActivity(Base):
    __tablename__ = "event_payment_activity"

    id: Mapped[int] = mapped_column(primary_key=True)
    batch_id: Mapped[UUID] = mapped_column(nullable=False, index=True)
    event_id: Mapped[int] = mapped_column(nullable=False, index=True)
    payments_count: Mapped[int] = mapped_column(nullable=False)
    tickets_count: Mapped[int] = mapped_column(nullable=False)
    total_amount: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
