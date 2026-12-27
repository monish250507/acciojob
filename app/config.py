from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://postgres@127.0.0.1:5433/tomato"
    redis_url: str = "redis://127.0.0.1:6379/0"
    jwt_secret: str = "dev-secret-change-me"
    jwt_ttl_seconds: int = 60 * 60 * 24
    webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300
    eval_enabled: bool = False
    admin_signup_code: str | None = None

    offer_ttl_seconds: int = 30
    rider_offline_seconds: int = 60
    dispatch_max_attempts: int = 10
    dispatch_radii_km: list[float] = [2.0, 4.0, 8.0]
    max_rider_speed_kmh: float = 150.0
    default_speed_kmh: float = 20.0
    ping_min_interval_ms: int = 1000

    anthropic_api_key: str | None = None
    openrouter_api_key: str | None = None
    inline_worker: bool = False   # run the dispatch worker inside the API process (single free-tier service)
    openrouter_model: str = "anthropic/claude-haiku-5.5"
    support_model: str = "claude-haiku-5-5"
    rate_limit_per_minute: int = 120


@lru_cache
def get_settings() -> Settings:
    return Settings()
