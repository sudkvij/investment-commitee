"""Application settings, loaded from environment variables and `.env`."""
from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # --- App -----------------------------------------------------------------
    environment: str = "local"
    log_level: str = "INFO"
    log_format: Literal["json", "console"] = "console"
    cors_origins: str = ""  # comma-separated

    # --- Provider credentials -------------------------------------------------
    anthropic_api_key: SecretStr | None = None
    openai_api_key: SecretStr | None = None

    # --- Models (one per role; defaults match the original scripts) -----------
    model_reasoning: str = "claude-opus-4-7"  # Portfolio Manager + Risk Officer
    model_specialist: str = "claude-sonnet-4-6"  # fundamentals / technicals / macro
    model_sentiment: str = "claude-haiku-4-5-20251001"
    model_bull: str = "claude-opus-4-7"
    model_bear: str = "gpt-4o"  # deliberately a different model family
    model_devil: str = "claude-sonnet-4-6"
    model_judge: str = "claude-sonnet-4-6"

    llm_max_concurrency: int = 8  # per process
    llm_max_retries: int = 3
    llm_timeout_s: float = 180.0

    # Offline modes (tests, demos, CI): no API keys or network needed.
    use_fake_llm: bool = False
    use_fake_market_data: bool = False

    # --- Risk rules -----------------------------------------------------------
    risk_max_vol: float = 0.60
    risk_max_size_pct: float = 3.0
    risk_min_confidence: int = 50

    # --- Storage --------------------------------------------------------------
    # PostgreSQL holds all state: runs, backtests, progress events, the job
    # queue and the market-data cache. postgres:// and postgresql:// URLs (as
    # cloud providers hand them out) are accepted and normalised.
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/investment_commitee"
    db_pool_size: int = 10
    db_max_overflow: int = 10
    auto_migrate: bool = True

    # --- Security -------------------------------------------------------------
    api_keys: str = ""  # comma-separated; empty disables auth (local dev only)
    rate_limit_enabled: bool = True
    rate_limit_runs: str = "20/minute"

    # --- Market-data cache TTLs (seconds) ------------------------------------
    cache_ttl_fundamentals_s: int = 3600
    cache_ttl_indicators_s: int = 900
    cache_ttl_news_s: int = 600
    cache_ttl_macro_s: int = 900

    # --- Jobs -------------------------------------------------------------------
    # true: the API process also executes jobs (single-container deploys, local dev).
    # false: API only enqueues; run `ic worker` processes to execute.
    run_worker_in_api: bool = True
    worker_concurrency: int = 4  # jobs at once, per worker process
    worker_poll_s: float = 5.0  # fallback poll when no NOTIFY arrives
    worker_heartbeat_s: float = 15.0
    worker_stale_after_s: float = 120.0  # a claimed job with no heartbeat this long is failed
    job_timeout_s: int = 6 * 3600
    worker_metrics_port: int | None = None
    backtest_max_decisions: int = 100  # spend guard: committee runs per backtest
    backtest_concurrency: int = 2

    @field_validator(
        "worker_metrics_port", "anthropic_api_key", "openai_api_key", mode="before"
    )
    @classmethod
    def _empty_to_none(cls, v: object) -> object:
        return None if v == "" else v

    @field_validator("database_url")
    @classmethod
    def _postgres_url(cls, v: str) -> str:
        for prefix in ("postgres://", "postgresql://", "postgresql+psycopg://",
                       "postgresql+psycopg2://"):
            if v.startswith(prefix):
                v = "postgresql+asyncpg://" + v[len(prefix):]
                break
        if not v.startswith("postgresql+asyncpg://"):
            raise ValueError("DATABASE_URL must be a PostgreSQL URL (postgresql://user:pass@host/db)")
        # libpq spells it sslmode=, asyncpg spells it ssl=
        return v.replace("sslmode=", "ssl=")

    @property
    def api_key_set(self) -> set[str]:
        return {k.strip() for k in self.api_keys.split(",") if k.strip()}

    @property
    def cors_origin_list(self) -> list[str]:
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
