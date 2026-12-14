import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiohttp import web
from faststream.rabbit import RabbitQueue
from pamqp.commands import Basic
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from payflow import processing, worker
from payflow.config import settings
from payflow.db import Outbox, Payment, sessions

pytestmark = pytest.mark.asyncio
PATH = "/api/v1/payments"
BODY = {
    "amount": "120.50",
    "currency": "RUB",
    "description": "order",
    "metadata": {"a": 1},
    "webhook_url": "https://example.org/hook",
}


async def events():
    async with sessions() as db:
        return list(
            await db.scalars(
                select(Outbox).order_by(Outbox.available_at, Outbox.attempt)
            )
        )


async def test_concurrent_idempotency(client):
    responses = await asyncio.gather(*(client.post(PATH, json=BODY) for _ in range(10)))
    assert all(r.status_code == 202 for r in responses)
    assert len({r.json()["payment_id"] for r in responses}) == 1
    assert len(await events()) == 1
    assert (await client.post(PATH, json=dict(BODY, amount=120.5))).status_code == 202
    assert (await client.post(PATH, json=dict(BODY, amount=10))).status_code == 409
    payment = (await client.get(f"{PATH}/{responses[0].json()['payment_id']}")).json()
    assert payment["metadata"] == BODY["metadata"]
    assert payment["status"] == "pending"


async def test_validation(client):
    assert (await client.get(f"{PATH}/{uuid4()}")).status_code == 404
    for bad in (
        {"currency": "JPY"},
        {"amount": 0},
        {"amount": "2.222"},
        {"webhook_url": "file:///tmp/x"},
    ):
        assert (await client.post(PATH, json=BODY | bad)).status_code == 422
    del client.headers["Idempotency-Key"]
    assert (await client.post(PATH, json=BODY)).status_code == 422
    del client.headers["X-API-Key"]
    assert (await client.post(PATH, json=BODY)).status_code == 401
    assert (await client.get(f"{PATH}/{uuid4()}")).status_code == 401
    assert not await events()


async def test_failed_outbox_insert_rolls_back_payment(client, monkeypatch):
    from payflow import api

    monkeypatch.setattr(
        api,
        "Outbox",
        lambda payment_id, stage: Outbox(payment_id=payment_id, stage="bad"),
    )
    with pytest.raises(IntegrityError):
        await client.post(PATH, json=BODY)
    async with sessions() as db:
        assert await db.scalar(select(func.count()).select_from(Payment)) == 0


async def test_relay_failure_then_concurrent_recovery(client):
    await client.post(PATH, json=BODY)
    sender = AsyncMock()
    sender.publish.return_value = None
    await worker.publish_one(sender)
    (event,) = await events()
    assert event.published_at is None and event.publish_failures == 1
    async with sessions.begin() as db:
        (await db.get(Outbox, event.id)).available_at = func.now()
    sender.publish.return_value = Basic.Ack()
    await asyncio.gather(*(worker.publish_one(sender) for _ in range(3)))
    assert sender.publish.await_count == 2
    assert {c.kwargs["message_id"] for c in sender.publish.await_args_list} == {
        str(event.id)
    }
    assert (await events())[0].published_at


async def test_concurrent_redelivery_and_exhaustion(client, monkeypatch):
    charge = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(processing, "gateway", charge)
    await client.post(PATH, json=BODY)
    for attempt in range(1, 4):
        event = (await events())[-1]
        assert event.attempt == attempt
        await asyncio.gather(processing.process(event.id), processing.process(event.id))
    assert charge.await_count == 3
    rows = await events()
    assert {e.stage for e in rows} == {"gateway", "dead_gateway", "webhook"}
    async with sessions() as db:
        assert (await db.get(Payment, event.payment_id)).status == "failed"


@pytest.mark.parametrize("eventual_success", [True, False])
async def test_real_broker_lost_confirm_and_http_retry(
    client, monkeypatch, unused_tcp_port, eventual_success
):
    import json

    # Exclusive names keep this independent of the development consumer.
    monkeypatch.setattr(
        worker, "QUEUE", RabbitQueue(str(uuid4()), exclusive=True, durable=False)
    )
    monkeypatch.setattr(
        worker, "DLQ", RabbitQueue(str(uuid4()), exclusive=True, durable=False)
    )
    monkeypatch.setattr(settings, "local_webhook_host", "127.0.0.1")
    charge = AsyncMock(return_value="succeeded")
    monkeypatch.setattr(processing, "gateway", charge)
    received = []

    async def hook(request):
        received.append((request.headers["Idempotency-Key"], await request.json()))
        return web.Response(
            status=204 if eventual_success and len(received) == 3 else 503
        )

    app = web.Application()
    app.router.add_post("/", hook)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
        response = await client.post(
            PATH, json=dict(BODY, webhook_url=f"http://127.0.0.1:{unused_tcp_port}/")
        )
        pid = response.json()["payment_id"]
        async with worker.create_broker() as broker:
            dlq = await broker.declare_queue(worker.DLQ)
            await broker.start()

            class LostConfirm:
                async def publish(self, *args, **kwargs):
                    await broker.publish(*args, **kwargs)
                    raise TimeoutError("connection lost after publish")

            await worker.publish_one(LostConfirm())
            async with asyncio.timeout(30):
                while True:
                    await worker.publish_one(broker)
                    rows = await events()
                    if len(rows) == (4 if eventual_success else 5) and all(
                        e.published_at and (e.handled_at or e.stage == "dead_webhook")
                        for e in rows
                    ):
                        break
                    await asyncio.sleep(0.1)
            assert charge.await_count == 1
            assert len(received) == 3
            assert all(
                key == pid and body["status"] == "succeeded" for key, body in received
            )
            hooks = sorted(
                (e for e in rows if e.stage == "webhook"), key=lambda e: e.attempt
            )
            for i in [1, 2]:
                assert (
                    hooks[i].available_at - hooks[i - 1].handled_at
                ).total_seconds() >= 2 ** (i - 1) - 0.1
            payment = (await client.get(f"{PATH}/{pid}")).json()
            assert payment["status"] == "succeeded"
            assert bool(payment["notified_at"]) == eventual_success
            msg = await dlq.get(fail=False)
            if eventual_success:
                assert msg is None
            else:
                dead = json.loads(msg.body)
                assert dead["payment_id"] == pid and dead["attempt"] == 3
                await msg.ack()
    finally:
        await runner.cleanup()


async def test_real_nack_after_commit(client, monkeypatch):
    monkeypatch.setattr(
        worker, "QUEUE", RabbitQueue(str(uuid4()), exclusive=True, durable=False)
    )
    charge = AsyncMock(return_value="failed")
    monkeypatch.setattr(processing, "gateway", charge)
    deliveries = []
    redelivered = asyncio.Event()

    async def crash_once(event_id):
        await processing.process(event_id)
        deliveries.append(event_id)
        if len(deliveries) == 1:
            raise ConnectionError("handler failed between commit and ACK")
        redelivered.set()

    monkeypatch.setattr(worker, "process", crash_once)
    await client.post(PATH, json=BODY)
    async with worker.create_broker() as broker:
        await broker.start()
        await worker.publish_one(broker)
        await asyncio.wait_for(redelivered.wait(), timeout=20)
    assert len(deliveries) == 2 and deliveries[0] == deliveries[1]
    charge.assert_awaited_once()
    assert [row.stage for row in await events()] == ["gateway", "webhook"]


async def test_unroutable_is_not_published(client, monkeypatch):
    monkeypatch.setattr(
        worker, "QUEUE", RabbitQueue(str(uuid4()), exclusive=True, durable=False)
    )
    await client.post(PATH, json=BODY)
    async with worker.create_broker() as broker:
        # A mandatory publish to an unbound routing key must fail even when
        # RabbitMQ confirms that the exchange received the message.
        monkeypatch.setattr(worker, "QUEUE", RabbitQueue(str(uuid4())))
        await worker.publish_one(broker)
    (event,) = await events()
    assert event.published_at is None and event.publish_failures == 1


async def test_invalid_messages_go_to_dlq(monkeypatch):
    dlq = RabbitQueue(str(uuid4()), exclusive=True, durable=False)
    queue = RabbitQueue(
        str(uuid4()),
        exclusive=True,
        durable=False,
        arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": dlq.name},
    )
    monkeypatch.setattr(worker, "QUEUE", queue)
    async with worker.create_broker() as broker:
        failed = await broker.declare_queue(dlq)
        await broker.start()
        for body in [{"event_id": "not-a-uuid"}, {"event_id": str(uuid4())}]:
            await broker.publish(body, queue=queue.name)
            async with asyncio.timeout(10):
                while (message := await failed.get(fail=False)) is None:
                    await asyncio.sleep(0.1)
            assert message.headers["x-death"][0]["reason"] == "rejected"
            await message.ack()
