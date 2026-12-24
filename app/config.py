from functools import lru_cache
import logging
import re
import secrets

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)


def normalize_async_database_url(url: str) -> str:
    """Convert postgres:// or postgresql:// URLs to postgresql+asyncpg:// for SQLAlchemy & Alembic."""
    if not url:
        return url
    normalized = url.strip()
    if normalized.startswith("postgres://"):
        normalized = "postgresql+asyncpg://" + normalized[len("postgres://") :]
    elif normalized.startswith("postgresql://"):
        normalized = "postgresql+asyncpg://" + normalized[len("postgresql://") :]
    # asyncpg expects `ssl=` instead of psycopg/libpq `sslmode=`
    normalized = re.sub(r"([?&])sslmode=", r"\1ssl=", normalized)
    return normalized


class Settings(BaseSettings):
    """Application settings loaded from environment variables or .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@127.0.0.1:5432/tomato_live"
    REDIS_URL: str = "redis://127.0.0.1:6379/0"
    JWT_SECRET: str = ""
    JWT_ALGORITHM: str = "HS256"
    JWT_EXPIRE_MINUTES: int = 1440

    ADMIN_EMAIL: str = ""
    ADMIN_PASSWORD: str = ""

    ENABLE_EVAL_HOOKS: bool = False
    PAYMENT_WEBHOOK_SECRET: str = "whsec_aiopen_r2_test"
    GEMINI_API_KEY: str = ""
    GEMINI_MODEL: str = "gemini-2.5-flash"

    DISPATCH_RADIUS_KM: float = 5.0
    DISPATCH_WORKERS: int = 4
    OFFER_TIMEOUT_SECONDS: int = 30
    OFFER_COOLDOWN_SECONDS: int = 30
    RIDER_OFFLINE_SECONDS: int = 60
    REAPER_INTERVAL_SECONDS: float = 2.0

    RATE_LIMIT_REQUESTS: int = 1000
    RATE_LIMIT_WINDOW_SECONDS: int = 60

    # Sized for free-tier managed PostgreSQL connection limits
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 10

    @field_validator("DATABASE_URL", mode="before")
    @classmethod
    def _normalize_db_url(cls, value: str) -> str:
        return normalize_async_database_url(value)

    @model_validator(mode="after")
    def ensure_jwt_secret(self) -> "Settings":
        if not self.JWT_SECRET or not self.JWT_SECRET.strip():
            logger.warning(
                "JWT_SECRET not configured; generated ephemeral per-process secret. "
                "Set a strong JWT_SECRET in production."
            )
            self.JWT_SECRET = secrets.token_urlsafe(32)
        return self


@lru_cache
def get_settings() -> Settings:
    """Return cached settings instance."""
    return Settings()
