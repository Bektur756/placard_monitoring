import asyncio
import logging

from app.queues.purchase_aggregates import PurchaseAggregateBatch, purchase_aggregate_queue_hub
from app.websocket.payment_activity import payment_activity_websocket_manager

logger = logging.getLogger(__name__)


class PaymentActivityWebSocketWorker:
    def __init__(self) -> None:
        self.task: asyncio.Task[None] | None = None
        self.queue: asyncio.Queue[PurchaseAggregateBatch] | None = None

    def start(self) -> None:
        if self.task is None:
            self.queue = purchase_aggregate_queue_hub.subscribe()
            self.task = asyncio.create_task(self.run())

    async def stop(self) -> None:
        if self.task is None:
            return

        self.task.cancel()
        try:
            await self.task
        except asyncio.CancelledError:
            pass
        finally:
            if self.queue is not None:
                purchase_aggregate_queue_hub.unsubscribe(self.queue)
                self.queue = None
            self.task = None

    async def run(self) -> None:
        if self.queue is None:
            return

        try:
            while True:
                items = await self.queue.get()
                await payment_activity_websocket_manager.broadcast(items)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Payment activity WebSocket worker failed")
            raise


payment_activity_ws_worker = PaymentActivityWebSocketWorker()
