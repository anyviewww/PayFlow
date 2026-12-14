import hashlib
import json
import secrets
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Security
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, JsonValue, field_validator
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from payflow.config import settings
from payflow.db import Outbox, Payment, sessions


def authenticate(
    key: str | None = Security(APIKeyHeader(name="X-API-Key", auto_error=False)),
):
    if not key or not secrets.compare_digest(
        key.encode(), settings.api_key.get_secret_value().encode()
    ):
        raise HTTPException(401, "Invalid API key")


app = FastAPI(dependencies=[Depends(authenticate)], openapi_url=None)


class CreatePayment(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=2)
    currency: Literal["RUB", "USD", "EUR"]
    description: str = Field(max_length=1000)
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    webhook_url: HttpUrl

    @field_validator("webhook_url")
    @classmethod
    def no_credentials(cls, url: HttpUrl):
        if url.username or url.password:
            raise ValueError("Webhook credentials are forbidden")
        return url

    def fingerprint(self):
        data = self.model_dump(mode="json")
        data["amount"] = format(self.amount, ".2f")
        return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


class Accepted(BaseModel):
    payment_id: UUID
    status: str
    created_at: datetime


class Details(Accepted):
    amount: Decimal
    currency: str
    description: str
    metadata: dict
    webhook_url: str
    processed_at: datetime | None
    notified_at: datetime | None


@app.post("/api/v1/payments", status_code=202)
async def create(
    body: CreatePayment,
    idempotency_key: Annotated[str, Header(pattern=r"^[!-~]{1,128}$")],
) -> Accepted:
    digest = body.fingerprint()
    async with sessions.begin() as db:
        statement = (
            insert(Payment)
            .values(
                idempotency_key=idempotency_key,
                fingerprint=digest,
                amount=body.amount,
                currency=body.currency,
                description=body.description,
                details=body.metadata,
                webhook_url=str(body.webhook_url),
            )
            .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
            .returning(Payment)
        )
        payment = await db.scalar(statement)
        if payment is None:
            payment = (
                await db.scalars(
                    select(Payment).where(Payment.idempotency_key == idempotency_key)
                )
            ).one()
            if payment.fingerprint != digest:
                raise HTTPException(
                    409, "Idempotency key already used with another payload"
                )
        else:
            db.add(Outbox(payment_id=payment.id, stage="gateway"))
        return Accepted(
            payment_id=payment.id, status=payment.status, created_at=payment.created_at
        )


@app.get("/api/v1/payments/{payment_id}")
async def get_payment(payment_id: UUID) -> Details:
    async with sessions() as db:
        payment = await db.get(Payment, payment_id)
        if payment is None:
            raise HTTPException(404, "Payment not found")
        return Details(
            payment_id=payment.id,
            status=payment.status,
            created_at=payment.created_at,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.details,
            webhook_url=payment.webhook_url,
            processed_at=payment.processed_at,
            notified_at=payment.notified_at,
        )
