from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ic.api.deps import rate_limit_runs, require_api_key
from ic.api.schemas import Page, RunCreate, RunOut, RunSummary
from ic.api.sse import event_stream, parse_last_event_id, sse_response
from ic.db import get_session, session_scope
from ic.db.models import Run, new_id
from ic.jobs.queue import enqueue
from ic.llm import missing_credentials
from ic.metrics import JOBS_SUBMITTED

router = APIRouter(prefix="/v1", tags=["runs"], dependencies=[Depends(require_api_key)])

COMMITTEE_ROLES = ["specialist", "sentiment", "reasoning"]
PIPELINE_ROLES = COMMITTEE_ROLES + ["bull", "bear", "devil", "judge"]


async def _create(session: AsyncSession, kind: str, ticker: str) -> Run:
    missing = missing_credentials(PIPELINE_ROLES if kind == "pipeline" else COMMITTEE_ROLES)  # type: ignore[arg-type]
    if missing:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            f"Server is missing credentials for this run type: {', '.join(missing)}",
        )
    run = Run(id=new_id(), kind=kind, ticker=ticker, status="queued")
    session.add(run)
    await enqueue(session, "run", run.id)
    await session.commit()  # run + queue entry atomically; NOTIFY fires here
    JOBS_SUBMITTED.labels(kind).inc()
    return run


@router.post("/committee/runs", status_code=status.HTTP_202_ACCEPTED, response_model=RunOut,
             summary="Run the 4-analyst committee + PM + risk officer",
             dependencies=[Depends(rate_limit_runs)])
async def create_committee_run(body: RunCreate,
                               session: AsyncSession = Depends(get_session)) -> Run:
    return await _create(session, "committee", body.ticker)


@router.post("/pipeline/runs", status_code=status.HTTP_202_ACCEPTED, response_model=RunOut,
             summary="Run the committee, then the adversarial debate on its output",
             dependencies=[Depends(rate_limit_runs)])
async def create_pipeline_run(body: RunCreate,
                              session: AsyncSession = Depends(get_session)) -> Run:
    return await _create(session, "pipeline", body.ticker)


@router.get("/runs", response_model=Page[RunSummary])
async def list_runs(
    ticker: str | None = None,
    kind: Literal["committee", "pipeline"] | None = None,
    status_: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
) -> dict:
    q = select(Run).order_by(Run.created_at.desc()).limit(limit).offset(offset)
    if ticker:
        q = q.where(Run.ticker == ticker.upper())
    if kind:
        q = q.where(Run.kind == kind)
    if status_:
        q = q.where(Run.status == status_)
    items = list(await session.scalars(q))
    return {"items": items, "limit": limit, "offset": offset}


async def _get_run(session: AsyncSession, run_id: str) -> Run:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Run not found")
    return run


@router.get("/runs/{run_id}", response_model=RunOut)
async def get_run(run_id: str, session: AsyncSession = Depends(get_session)) -> Run:
    return await _get_run(session, run_id)


@router.get("/runs/{run_id}/events", summary="Server-Sent Events: node-by-node progress",
            response_class=StreamingResponse)
async def run_events(run_id: str, request: Request, session: AsyncSession = Depends(get_session),
                     last_event_id: str | None = Header(default=None)) -> StreamingResponse:
    await _get_run(session, run_id)

    async def get_status() -> str | None:
        async with session_scope() as s:
            r = await s.get(Run, run_id)
            return r.status if r else None

    return sse_response(event_stream(request.app.state.listener, run_id, get_status,
                                     parse_last_event_id(last_event_id)))
