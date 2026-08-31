import asyncio
from app.schemas.payments import EventPaymentActivityAggregate


PurchaseAggregateBatch = list[EventPaymentActivityAggregate]


class PurchaseAggregateQueueHub:
    def __init__(self) -> None:
        self._queues: set[asyncio.Queue[PurchaseAggregateBatch]] = set()

    def subscribe(self) -> asyncio.Queue[PurchaseAggregateBatch]:
        queue: asyncio.Queue[PurchaseAggregateBatch] = asyncio.Queue()
        self._queues.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[PurchaseAggregateBatch]) -> None:
        self._queues.discard(queue)

    async def publish(self, items: PurchaseAggregateBatch) -> None:
        for queue in tuple(self._queues):
            await queue.put(list(items))


purchase_aggregate_queue_hub = PurchaseAggregateQueueHub()
