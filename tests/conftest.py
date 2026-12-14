from uuid import uuid4

import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.schema import CreateSchema, DropSchema

from payflow.api import app
from payflow.config import settings
from payflow.db import Base, sessions


@pytest_asyncio.fixture(autouse=True)
async def isolated_schema():
    schema = f"test_{uuid4().hex}"
    engine = create_async_engine(
        settings.database_url,
        execution_options={"schema_translate_map": {None: schema}},
    )
    async with engine.begin() as conn:
        await conn.execute(CreateSchema(schema))
        await conn.run_sync(Base.metadata.create_all)
    original = sessions.kw["bind"]
    sessions.configure(bind=engine)
    try:
        yield
    finally:
        sessions.configure(bind=original)
        async with engine.begin() as conn:
            await conn.execute(DropSchema(schema, cascade=True))
        await engine.dispose()


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={
            "X-API-Key": settings.api_key.get_secret_value(),
            "Idempotency-Key": "order-1",
        },
    ) as http:
        yield http
