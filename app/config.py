from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables or .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@127.0.0.1:5432/tomato_live"
    REDIS_URL: str = "redis://127.0.0.1:6379/0"
    JWT_SECRET: str = "dev_tomato_live_jwt_secret_change_in_prod"
    JWT_ALGORITHM: str = "HS256"
    JWT_EXPIRE_MINUTES: int = 1440

    ENABLE_EVAL_HOOKS: bool = True
    PAYMENT_WEBHOOK_SECRET: str = "whsec_aiopen_r2_test"
    GEMINI_API_KEY: str = ""
    GEMINI_MODEL: str = "gemini-2.5-flash"

    DISPATCH_RADIUS_KM: float = 5.0
    OFFER_TIMEOUT_SECONDS: int = 30
    RIDER_OFFLINE_SECONDS: int = 60
    REAPER_INTERVAL_SECONDS: float = 2.0

    RATE_LIMIT_REQUESTS: int = 1000
    RATE_LIMIT_WINDOW_SECONDS: int = 60

    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 20


@lru_cache
def get_settings() -> Settings:
    """Return cached settings instance."""
    return Settings()
