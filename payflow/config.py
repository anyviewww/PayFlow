from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    database_url: str = "postgresql+asyncpg://payflow:payflow@localhost:5432/payflow"
    rabbit_url: str = "amqp://payflow:payflow@localhost:5672/"
    api_key: SecretStr = Field(min_length=1)
    # Explicit exception for a trusted local receiver during development.
    local_webhook_host: str | None = None


settings = Settings()
