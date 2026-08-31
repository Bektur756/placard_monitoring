from collections.abc import Sequence
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import EventPaymentActivity
from app.schemas.payments import EventPaymentActivityAggregate


class BaseRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session


class EventPaymentActivityRepository(BaseRepository):
    async def insert_batch(
        self,
        batch_id: UUID,
        items: Sequence[EventPaymentActivityAggregate],
    ) -> None:
        if not items:
            return

        self.session.add_all(
            EventPaymentActivity(batch_id=batch_id, **item.model_dump())
            for item in items
        )


__all__ = ["BaseRepository", "EventPaymentActivityRepository"]
