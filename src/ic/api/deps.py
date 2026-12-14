"""Auth and rate limiting."""
from __future__ import annotations

import hashlib
import re
import secrets
from datetime import UTC, datetime

from fastapi import Header, HTTPException, Request, status
from sqlalchemy.dialects.postgresql import insert

from ic.config import get_settings
from ic.db import session_scope
from ic.db.models import RateLimitWindow


async def require_api_key(x_api_key: str | None = Header(default=None)) -> None:
    keys = get_settings().api_key_set
    if not keys:  # auth disabled (local dev) — a warning is logged at startup
        return
    if x_api_key and any(secrets.compare_digest(x_api_key, k) for k in keys):
        return
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Missing or invalid X-API-Key header",
        headers={"WWW-Authenticate": "ApiKey"},
    )


_PERIODS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
_RATE_RE = re.compile(r"^\s*(\d+)\s*(?:/|per)\s*(second|minute|hour|day)s?\s*$", re.I)


def parse_rate(spec: str) -> tuple[int, int]:
    """'20/minute' -> (20, 60)."""
    m = _RATE_RE.match(spec)
    if not m:
        raise ValueError(f"Invalid rate limit {spec!r}; expected e.g. '20/minute'")
    return int(m.group(1)), _PERIODS[m.group(2).lower()]


async def rate_limit_runs(request: Request) -> None:
    """Fixed-window limit on job creation, per API key (or client IP when auth
    is off). Counters live in Postgres, so the limit holds across replicas."""
    s = get_settings()
    if not s.rate_limit_enabled:
        return
    limit, period = parse_rate(s.rate_limit_runs)
    ident = request.headers.get("x-api-key") or (request.client.host if request.client else "?")
    key = "runs:" + hashlib.sha256(ident.encode()).hexdigest()[:40]  # never store raw keys
    now = int(datetime.now(UTC).timestamp())
    window = datetime.fromtimestamp(now - now % period, UTC)

    ins = insert(RateLimitWindow).values(key=key, window_start=window, count=1)
    stmt = ins.on_conflict_do_update(
        index_elements=[RateLimitWindow.key, RateLimitWindow.window_start],
        set_={"count": RateLimitWindow.count + 1},
    ).returning(RateLimitWindow.count)
    async with session_scope() as session:
        count = (await session.execute(stmt)).scalar_one()
        await session.commit()
    if count > limit:
        retry_after = period - now % period
        raise HTTPException(
            status.HTTP_429_TOO_MANY_REQUESTS,
            f"Rate limit exceeded: {s.rate_limit_runs} (RATE_LIMIT_RUNS)",
            headers={"Retry-After": str(retry_after)},
        )
