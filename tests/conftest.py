"""Tests run offline against a real PostgreSQL: fake LLMs, synthetic market data.

Postgres comes from TEST_DATABASE_URL if set (CI uses a service container),
otherwise a throwaway server is started with the `pgserver` dev dependency.
"""
from __future__ import annotations

import os
import tempfile
from contextlib import asynccontextmanager

_pg_server = None
_db_url = os.environ.get("TEST_DATABASE_URL")
if not _db_url:
    import pgserver

    _pg_server = pgserver.get_server(tempfile.mkdtemp(prefix="ic-pg-"), cleanup_mode="delete")
    _db_url = _pg_server.get_uri()

os.environ.update({
    "USE_FAKE_LLM": "true",
    "USE_FAKE_MARKET_DATA": "true",
    "DATABASE_URL": _db_url,
    "API_KEYS": "test-key",
    "RATE_LIMIT_RUNS": "1000/minute",
    "ANTHROPIC_API_KEY": "",
    "OPENAI_API_KEY": "",
    "RUN_WORKER_IN_API": "true",
    "WORKER_POLL_S": "0.5",
})

import pytest  # noqa: E402
from httpx import ASGITransport, AsyncClient  # noqa: E402

from ic.config import get_settings  # noqa: E402
from ic.llm import reset_models  # noqa: E402


def pytest_sessionfinish(session, exitstatus):
    if _pg_server is not None:
        _pg_server.cleanup()


@pytest.fixture(autouse=True)
def _fresh_settings():
    get_settings.cache_clear()
    reset_models()
    yield
    get_settings.cache_clear()
    reset_models()


@pytest.fixture
async def market():
    """Market service with the in-memory cache (no database needed)."""
    from ic.market import init_market

    m = init_market(get_settings())
    yield m
    await m.close()


@asynccontextmanager
async def _app_client(**env: str):
    from ic.api.app import create_app

    mp = pytest.MonkeyPatch()
    for k, v in env.items():
        mp.setenv(k, v)
    get_settings.cache_clear()
    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = ASGITransport(app=app)
            async with AsyncClient(transport=transport, base_url="http://test",
                                   headers={"X-API-Key": "test-key"}) as c:
                c.app = app  # type: ignore[attr-defined]
                yield c
    finally:
        mp.undo()
        get_settings.cache_clear()


@pytest.fixture
async def client():
    async with _app_client() as c:
        yield c


@pytest.fixture
def app_client():
    """Factory: `async with app_client(RUN_WORKER_IN_API="false") as c:`."""
    return _app_client
