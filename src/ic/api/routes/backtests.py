from __future__ import annotations

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ic.api.deps import rate_limit_runs, require_api_key
from ic.api.routes.runs import COMMITTEE_ROLES
from ic.api.schemas import BacktestCreate, BacktestOut, BacktestSummary, Page
from ic.api.sse import event_stream, parse_last_event_id, sse_response
from ic.backtest.engine import CAVEATS, count_decisions
from ic.config import get_settings
from ic.db import get_session, session_scope
from ic.db.models import Backtest, new_id
from ic.jobs.queue import enqueue
from ic.llm import missing_credentials
from ic.metrics import JOBS_SUBMITTED

router = APIRouter(prefix="/v1/backtests", tags=["backtests"],
                   dependencies=[Depends(require_api_key)])


def _out(b: Backtest) -> BacktestOut:
    out = BacktestOut.model_validate(b)
    out.caveats = CAVEATS
    return out


@router.post("", status_code=status.HTTP_202_ACCEPTED, response_model=BacktestOut,
             summary="Walk-forward backtest of the committee (framework, not research grade)",
             dependencies=[Depends(rate_limit_runs)])
async def create_backtest(body: BacktestCreate,
                          session: AsyncSession = Depends(get_session)) -> BacktestOut:
    missing = missing_credentials(COMMITTEE_ROLES)  # type: ignore[arg-type]
    if missing:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE,
                            f"Server is missing credentials: {', '.join(missing)}")
    start, end = body.start.isoformat(), body.end.isoformat()
    n = count_decisions(body.universe, start, end, body.rebalance_freq)
    cap = get_settings().backtest_max_decisions
    if n == 0:
        raise HTTPException(422,
                            "Window contains fewer than two rebalance dates")
    if n > cap:
        raise HTTPException(
            422,
            f"Backtest needs {n} committee runs (~{n * 6} LLM calls); the limit is "
            f"{cap} (BACKTEST_MAX_DECISIONS). Shorten the window or the universe.",
        )
    b = Backtest(id=new_id(), universe=body.universe, start_date=start, end_date=end,
                 rebalance_freq=body.rebalance_freq, status="queued",
                 progress={"done": 0, "total": n})
    session.add(b)
    await enqueue(session, "backtest", b.id)
    await session.commit()
    JOBS_SUBMITTED.labels("backtest").inc()
    return _out(b)


@router.get("", response_model=Page[BacktestSummary])
async def list_backtests(limit: int = Query(default=50, ge=1, le=200),
                         offset: int = Query(default=0, ge=0),
                         session: AsyncSession = Depends(get_session)) -> dict:
    q = select(Backtest).order_by(Backtest.created_at.desc()).limit(limit).offset(offset)
    return {"items": list(await session.scalars(q)), "limit": limit, "offset": offset}


async def _get(session: AsyncSession, backtest_id: str) -> Backtest:
    b = await session.get(Backtest, backtest_id)
    if b is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Backtest not found")
    return b


@router.get("/{backtest_id}", response_model=BacktestOut)
async def get_backtest(backtest_id: str, session: AsyncSession = Depends(get_session)) -> BacktestOut:
    return _out(await _get(session, backtest_id))


@router.get("/{backtest_id}/events", response_class=StreamingResponse,
            summary="Server-Sent Events: one event per committee decision")
async def backtest_events(backtest_id: str, request: Request, session: AsyncSession = Depends(get_session),
                          last_event_id: str | None = Header(default=None)) -> StreamingResponse:
    await _get(session, backtest_id)

    async def get_status() -> str | None:
        async with session_scope() as s:
            b = await s.get(Backtest, backtest_id)
            return b.status if b else None

    return sse_response(event_stream(request.app.state.listener, backtest_id, get_status,
                                     parse_last_event_id(last_event_id)))
