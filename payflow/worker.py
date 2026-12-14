import asyncio
import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID

from faststream import AckPolicy
from faststream.exceptions import RejectMessage
from faststream.rabbit import Channel, RabbitBroker, RabbitMessage, RabbitQueue
from pamqp.commands import Basic
from sqlalchemy import func, select

from payflow.config import settings
from payflow.db import Outbox, sessions
from payflow.processing import UnknownEvent, process

log = logging.getLogger(__name__)
DLQ = RabbitQueue("payments.dlq", durable=True)
QUEUE = RabbitQueue(
    "payments.new",
    durable=True,
    arguments={
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": DLQ.name,
    },
)


async def publish_one(sender: RabbitBroker) -> bool:
    # Keep the row locked through the broker confirm. A crash before commit
    # will publish the same event id again, never silently lose the event.
    async with sessions.begin() as db:
        event = await db.scalar(
            select(Outbox)
            .where(Outbox.published_at.is_(None), Outbox.available_at <= func.now())
            .order_by(Outbox.available_at)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if event is None:
            return False
        dead = event.stage.startswith("dead_")
        payload = {
            "event_id": str(event.id),
            "payment_id": str(event.payment_id),
            "stage": event.stage,
            "attempt": event.attempt,
            "error": event.error,
        }
        try:
            async with asyncio.timeout(10):
                result = await sender.publish(
                    payload,
                    queue=DLQ.name if dead else QUEUE.name,
                    persist=True,
                    message_id=str(event.id),
                    mandatory=True,
                )
                if not isinstance(result, Basic.Ack):
                    raise TypeError("Missing publisher confirm")
        except Exception:
            log.exception("Publish failed: %s", event.id)
            event.publish_failures += 1
            delay = 2 ** min(event.publish_failures - 1, 6)
            event.available_at = datetime.now(UTC) + timedelta(seconds=delay)
        else:
            event.published_at = datetime.now(UTC)
        return True


async def consume(message: RabbitMessage):
    try:
        body = await message.decode()
        event_id = UUID(body["event_id"])
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RejectMessage(requeue=False) from exc
    try:
        await process(event_id)
    except UnknownEvent as exc:
        raise RejectMessage(requeue=False) from exc
    except Exception:
        # Database unavailable or commit outcome unknown. Leave this delivery
        # retryable; only committed business attempts count towards the limit.
        await asyncio.sleep(2)
        raise


def create_broker() -> RabbitBroker:
    broker = RabbitBroker(
        settings.rabbit_url,
        default_channel=Channel(
            prefetch_count=1,
            publisher_confirms=True,
            on_return_raises=True,
        ),
    )
    broker.subscriber(QUEUE, ack_policy=AckPolicy.NACK_ON_ERROR, no_reply=True)(consume)
    return broker


async def run():
    broker = create_broker()
    async with broker:
        await broker.declare_queue(DLQ)
        await broker.start()
        while True:
            try:
                if not await publish_one(broker):
                    await asyncio.sleep(0.25)
            except Exception:
                log.exception("Outbox database error")
                await asyncio.sleep(2)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run())
