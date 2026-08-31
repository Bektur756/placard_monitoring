import asyncio
import logging
from dataclasses import dataclass
from uuid import UUID, uuid4

from aiokafka import AIOKafkaConsumer
from pydantic import ValidationError

from app.config.settings import settings
from app.database.db import database
from app.queues.purchase_aggregates import purchase_aggregate_queue_hub
from app.schemas.payments import EventPaymentActivityAggregate, PurchaseEventMessage


logger = logging.getLogger(__name__)


@dataclass
class EventPurchaseAggregation:
    event_id: int
    payments_count: int = 0
    tickets_count: int = 0
    total_amount: int = 0

    def to_schema(self) -> EventPaymentActivityAggregate:
        return EventPaymentActivityAggregate(
            event_id=self.event_id,
            payments_count=self.payments_count,
            tickets_count=self.tickets_count,
            total_amount=self.total_amount,
        )


@dataclass(frozen=True)
class PurchaseBatchAggregation:
    items: list[EventPurchaseAggregation]
    batch_id: UUID | None = None

    @property
    def payments_count(self) -> int:
        return sum(item.payments_count for item in self.items)

    @property
    def tickets_count(self) -> int:
        return sum(item.tickets_count for item in self.items)

    @property
    def total_amount(self) -> int:
        return sum(item.total_amount for item in self.items)

    def as_list(self) -> list[EventPaymentActivityAggregate]:
        return [item.to_schema() for item in self.items]


class PurchaseEventConsumer:
    def __init__(self) -> None:
        self.task: asyncio.Task[None] | None = None
        self.consumer: AIOKafkaConsumer | None = None

    def start(self) -> None:
        if self.task is None:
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
            self.task = None

    async def run(self) -> None:
        while True:
            try:
                await self._consume()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Purchase event consumer failed; restarting in 1 second")
                await asyncio.sleep(1)

    async def _consume(self) -> None:
        self.consumer = AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_consumer_group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

        try:
            await self.consumer.start()
            logger.info(
                "Started purchase event consumer: topic=%s max_records=%s batch_timeout_ms=%s",
                settings.kafka_topic,
                settings.kafka_consumer_max_records,
                settings.kafka_consumer_batch_timeout_ms,
            )

            while True:
                records_by_partition = await self.consumer.getmany(
                    timeout_ms=settings.kafka_consumer_batch_timeout_ms,
                    max_records=settings.kafka_consumer_max_records,
                )
                records_count = sum(len(records) for records in records_by_partition.values())
                batch: list[PurchaseEventMessage] = []
                for records in records_by_partition.values():
                    for record in records:
                        message = self._decode_record(record.value)
                        if message is not None:
                            batch.append(message)

                if records_count == 0:
                    continue

                if not batch:
                    logger.warning(
                        "Skipping Kafka batch because all %s records were invalid",
                        records_count,
                    )
                    await self.consumer.commit()
                    continue

                aggregation = await self.handle_batch(batch)
                await self.consumer.commit()
                await self.publish_batch(aggregation)
        except asyncio.CancelledError:
            raise
        finally:
            if self.consumer is not None:
                await self.consumer.stop()
                self.consumer = None

    async def handle_batch(self, batch: list[PurchaseEventMessage]) -> PurchaseBatchAggregation:
        aggregation = aggregate_purchase_events(batch)
        items = aggregation.as_list()
        if items:
            batch_id = uuid4()
            async with database.session() as db:
                await db.event_payment_activity.insert_batch(batch_id, items)
                await db.commit()
            aggregation = PurchaseBatchAggregation(items=aggregation.items, batch_id=batch_id)

        logger.info(
            "Aggregated tickets.purchased batch: payments=%s tickets=%s total_amount=%s events=%s",
            aggregation.payments_count,
            aggregation.tickets_count,
            aggregation.total_amount,
            items,
        )
        return aggregation

    async def publish_batch(self, aggregation: PurchaseBatchAggregation) -> None:
        items = aggregation.as_list()
        if not items or aggregation.batch_id is None:
            return

        try:
            await purchase_aggregate_queue_hub.publish(items)
        except Exception:
            logger.exception("Failed to publish purchase aggregation to internal queues")

    @staticmethod
    def _decode_record(value: bytes) -> PurchaseEventMessage | None:
        try:
            return PurchaseEventMessage.model_validate_json(value)
        except ValidationError as exc:
            logger.warning("Invalid tickets.purchased Kafka payload: %s", exc.errors())
            return None


def aggregate_purchase_events(events: list[PurchaseEventMessage]) -> PurchaseBatchAggregation:
    items_by_event_id: dict[int, EventPurchaseAggregation] = {}

    for event in events:
        event_id = event.event_id
        item = items_by_event_id.setdefault(
            event_id,
            EventPurchaseAggregation(event_id=event_id),
        )
        item.payments_count += 1
        item.tickets_count += event.tickets_count
        item.total_amount += event.total_amount

    return PurchaseBatchAggregation(items=list(items_by_event_id.values()))


purchase_event_consumer = PurchaseEventConsumer()
