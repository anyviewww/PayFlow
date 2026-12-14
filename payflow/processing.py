import asyncio
import hashlib
import ipaddress
import logging
import random
import socket
from datetime import UTC, datetime, timedelta
from uuid import UUID

import aiohttp
from yarl import URL

from payflow.config import settings
from payflow.db import Outbox, Payment, sessions

log = logging.getLogger(__name__)
MAX_ATTEMPTS = 3


class UnknownEvent(Exception):
    pass


class WebhookError(Exception):
    pass


async def gateway(payment_id: UUID) -> str:
    await asyncio.sleep(random.uniform(2, 5))
    # Stable outcome for the same merchant reference even after a crash.
    sample = int.from_bytes(hashlib.sha256(payment_id.bytes).digest(), "big")
    return "failed" if sample % 10 == 0 else "succeeded"


def public_socket(addr_info):
    family, kind, proto, _, address = addr_info
    ip = ipaddress.ip_address(address[0])
    if not ip.is_global or ip.is_multicast:
        raise OSError("Non-public webhook destination")
    return socket.socket(family, kind, proto)


async def notify(payment: Payment):
    url = URL(payment.webhook_url)
    local = settings.local_webhook_host and url.host == settings.local_webhook_host
    connector = aiohttp.TCPConnector(socket_factory=None if local else public_socket)
    payload = {
        "payment_id": str(payment.id),
        "status": payment.status,
        "amount": str(payment.amount),
        "currency": payment.currency,
        "processed_at": payment.processed_at.isoformat(),
    }
    async with (
        aiohttp.ClientSession(
            connector=connector, timeout=aiohttp.ClientTimeout(total=5)
        ) as client,
        client.post(
            url,
            json=payload,
            allow_redirects=False,
            headers={"Idempotency-Key": str(payment.id)},
        ) as response,
    ):
        if not 200 <= response.status < 300:
            raise WebhookError(f"HTTP {response.status}")


def schedule_failure(db, event: Outbox, payment: Payment, reason: str, now: datetime):
    event.error = reason
    if event.attempt < MAX_ATTEMPTS:
        db.add(
            Outbox(
                payment_id=payment.id,
                stage=event.stage,
                attempt=event.attempt + 1,
                available_at=now + timedelta(seconds=2 ** (event.attempt - 1)),
            )
        )
    else:
        db.add(
            Outbox(
                payment_id=payment.id,
                stage=f"dead_{event.stage}",
                attempt=event.attempt,
                error=f"{event.stage}: {reason}",
            )
        )
        if event.stage == "gateway":
            payment.status = "failed"
            payment.processed_at = now
            db.add(Outbox(payment_id=payment.id, stage="webhook"))


async def process(event_id: UUID):
    async with sessions.begin() as db:
        event = await db.get(Outbox, event_id, with_for_update=True)
        if event is None or event.stage.startswith("dead_"):
            raise UnknownEvent(event_id)
        if event.handled_at:
            return

        payment = await db.get(Payment, event.payment_id, with_for_update=True)
        charge = event.stage == "gateway" and payment.status == "pending"
        send = event.stage == "webhook" and payment.notified_at is None
        # Only external operations spend the retry budget. Database failures
        # bubble up to FastStream instead of committing a partial transition.
        try:
            if charge:
                async with asyncio.timeout(6):
                    outcome = await gateway(payment.id)
            elif send:
                await notify(payment)
        except Exception as exc:
            if not isinstance(
                exc, (OSError, aiohttp.ClientError, WebhookError, ValueError)
            ):
                log.exception("Unexpected external failure for event %s", event.id)
            reason = str(exc) if isinstance(exc, WebhookError) else type(exc).__name__
            log.warning("Event %s attempt %s: %s", event.id, event.attempt, reason)
            schedule_failure(db, event, payment, reason, datetime.now(UTC))
        else:
            if charge:
                payment.status = outcome
                payment.processed_at = datetime.now(UTC)
                db.add(Outbox(payment_id=payment.id, stage="webhook"))
            elif send:
                payment.notified_at = datetime.now(UTC)
        event.handled_at = datetime.now(UTC)
