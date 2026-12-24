from functools import lru_cache
import logging
import secrets

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)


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

    ENABLE_EVAL_HOOKS: bool = False
    PAYMENT_WEBHOOK_SECRET: str = "whsec_aiopen_r2_test"
    GEMINI_API_KEY: str = ""
    GEMINI_MODEL: str = "gemini-2.5-flash"

    DISPATCH_RADIUS_KM: float = 5.0
    OFFER_TIMEOUT_SECONDS: int = 30
    OFFER_COOLDOWN_SECONDS: int = 30
    RIDER_OFFLINE_SECONDS: int = 60
    REAPER_INTERVAL_SECONDS: float = 2.0

    RATE_LIMIT_REQUESTS: int = 1000
    RATE_LIMIT_WINDOW_SECONDS: int = 60

    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 20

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
