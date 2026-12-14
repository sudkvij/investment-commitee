"""Job execution (called by the Postgres-backed worker, see ic.jobs.queue).

Each job: mark running -> preflight market data (fail fast before any LLM spend)
-> run the graph(s), appending a JobEvent (+ NOTIFY) per finished node ->
persist the typed result, token usage, a terminal event and the queue-row
removal in ONE transaction (the SSE stream relies on that ordering).
"""
from __future__ import annotations

import time
from datetime import timedelta
from typing import Any

import structlog
from langchain_core.callbacks import get_usage_metadata_callback
from sqlalchemy import delete, update

from ic.agents import run_committee, run_pipeline
from ic.backtest import engine as bt
from ic.config import get_settings
from ic.db import EVENTS_CHANNEL, notify, session_scope
from ic.db.models import (
    Backtest,
    JobEvent,
    MarketCacheEntry,
    QueueItem,
    RateLimitWindow,
    Run,
    utcnow,
)
from ic.domain import clean_json
from ic.market import get_market
from ic.metrics import JOB_DURATION, JOBS_FINISHED, LLM_TOKENS

log = structlog.get_logger(__name__)


async def emit(job_id: str, event: str, node: str | None = None, data: Any = None) -> None:
    async with session_scope() as s:
        s.add(JobEvent(job_id=job_id, event=event, node=node, data=clean_json(data)))
        await notify(s, EVENTS_CHANNEL, job_id)
        await s.commit()


def _usage(cb_usage: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for model, u in (cb_usage or {}).items():
        u = dict(u)
        out[model] = {
            "input_tokens": u.get("input_tokens", 0),
            "output_tokens": u.get("output_tokens", 0),
            "total_tokens": u.get("total_tokens", 0),
        }
        LLM_TOKENS.labels(model, "input").inc(out[model]["input_tokens"])
        LLM_TOKENS.labels(model, "output").inc(out[model]["output_tokens"])
    return out


async def _claim(model: type[Run] | type[Backtest], job_id: str) -> bool:
    """Atomically move queued -> running; False if already claimed/missing."""
    async with session_scope() as s:
        res = await s.execute(
            update(model)
            .where(model.id == job_id, model.status == "queued")
            .values(status="running", started_at=utcnow())
        )
        await s.commit()
        return bool(getattr(res, "rowcount", 0))


async def _finish(model: type[Run] | type[Backtest], job_id: str, status: str,
                  event_data: dict[str, Any], **values: Any) -> None:
    async with session_scope() as s:
        await s.execute(
            update(model).where(model.id == job_id)
            .values(status=status, finished_at=utcnow(), **values)
        )
        s.add(JobEvent(job_id=job_id, event="completed" if status == "succeeded" else "failed",
                       data=clean_json(event_data)))
        await s.execute(delete(QueueItem).where(QueueItem.id == job_id))
        await notify(s, EVENTS_CHANNEL, job_id)
        await s.commit()


async def execute_run(run_id: str) -> None:
    if not await _claim(Run, run_id):
        log.warning("run.skip_not_queued", run_id=run_id)
        return
    async with session_scope() as s:
        run = await s.get(Run, run_id)
        assert run is not None
        kind, ticker = run.kind, run.ticker

    structlog.contextvars.bind_contextvars(job_id=run_id, kind=kind, ticker=ticker)
    t0 = time.monotonic()
    await emit(run_id, "started")
    log.info("run.started")
    try:
        await get_market().indicators(ticker)  # preflight: unknown ticker fails here, free

        async def on_event(node: str, update_: dict[str, Any]) -> None:
            await emit(run_id, "node_completed", node, update_)

        summary: dict[str, Any]
        with get_usage_metadata_callback() as cb:
            if kind == "committee":
                committee = await run_committee(ticker, on_event=on_event)
                payload = committee.model_dump()
                summary = {"final_action": committee.final_action}
            else:
                pipeline = await run_pipeline(ticker, on_event=on_event)
                payload = pipeline.model_dump()
                summary = {"committee": pipeline.committee.final_action,
                           "debate": pipeline.debate.final_decision}
            usage = _usage(cb.usage_metadata)
        payload = clean_json(payload)
        await _finish(Run, run_id, "succeeded", summary, result=payload, usage=usage)
        JOBS_FINISHED.labels(kind, "succeeded").inc()
        log.info("run.succeeded", **summary)
    except Exception as exc:  # noqa: BLE001 — persist any failure on the run
        log.exception("run.failed")
        msg = f"{type(exc).__name__}: {exc}"[:4000]
        await _finish(Run, run_id, "failed", {"error": msg}, error=msg)
        JOBS_FINISHED.labels(kind, "failed").inc()
    finally:
        JOB_DURATION.labels(kind).observe(time.monotonic() - t0)
        structlog.contextvars.clear_contextvars()


async def execute_backtest(backtest_id: str) -> None:
    if not await _claim(Backtest, backtest_id):
        log.warning("backtest.skip_not_queued", backtest_id=backtest_id)
        return
    async with session_scope() as s:
        b = await s.get(Backtest, backtest_id)
        assert b is not None
        universe, start, end, freq = list(b.universe), b.start_date, b.end_date, b.rebalance_freq

    structlog.contextvars.bind_contextvars(job_id=backtest_id, kind="backtest")
    t0 = time.monotonic()
    await emit(backtest_id, "started")
    log.info("backtest.started", universe=universe, start=start, end=end)
    market = get_market()
    try:
        for t in universe:  # preflight
            await market.indicators(t)

        async def on_progress(done: int, total: int, info: dict[str, Any]) -> None:
            async with session_scope() as s:
                await s.execute(update(Backtest).where(Backtest.id == backtest_id)
                                .values(progress={"done": done, "total": total}))
                s.add(JobEvent(job_id=backtest_id, event="decision", node=info["ticker"],
                               data=clean_json({**info, "done": done, "total": total})))
                await notify(s, EVENTS_CHANNEL, backtest_id)
                await s.commit()

        with get_usage_metadata_callback() as cb:
            trades = await bt.walk_forward(
                universe, start, end, freq,
                decide=run_committee,
                price_history=market.price_history,
                on_progress=on_progress,
                concurrency=get_settings().backtest_concurrency,
            )
            usage = _usage(cb.usage_metadata)

        curve = bt.equity_curve(trades)
        metrics = bt.compute_metrics(trades, curve)
        await _finish(
            Backtest, backtest_id, "succeeded", metrics.model_dump(),
            metrics=clean_json(metrics.model_dump()),
            trades=clean_json([t.model_dump() for t in trades]),
            equity_curve=clean_json([p.model_dump() for p in bt.curve_points(curve)]),
            usage=usage,
        )
        JOBS_FINISHED.labels("backtest", "succeeded").inc()
        log.info("backtest.succeeded", trades=len(trades))
    except Exception as exc:  # noqa: BLE001
        log.exception("backtest.failed")
        msg = f"{type(exc).__name__}: {exc}"[:4000]
        await _finish(Backtest, backtest_id, "failed", {"error": msg}, error=msg)
        JOBS_FINISHED.labels("backtest", "failed").inc()
    finally:
        JOB_DURATION.labels("backtest").observe(time.monotonic() - t0)
        structlog.contextvars.clear_contextvars()


MODELS: dict[str, type[Run] | type[Backtest]] = {"run": Run, "backtest": Backtest}


async def dequeue(job_id: str) -> None:
    async with session_scope() as s:
        await s.execute(delete(QueueItem).where(QueueItem.id == job_id))
        await s.commit()


async def fail_job(kind: str, job_id: str, reason: str) -> bool:
    """Mark a non-terminal job failed (with its terminal event) and drop it from
    the queue. Used for timeouts, worker shutdown and lost workers. Never
    re-queues: a retry would re-bill every LLM call, so the client resubmits."""
    model = MODELS[kind]
    async with session_scope() as s:
        res = await s.execute(
            update(model).where(model.id == job_id, model.status.in_(("queued", "running")))
            .values(status="failed", finished_at=utcnow(), error=reason)
        )
        changed = bool(getattr(res, "rowcount", 0))
        if changed:
            s.add(JobEvent(job_id=job_id, event="failed", data={"error": reason}))
            await notify(s, EVENTS_CHANNEL, job_id)
        await s.execute(delete(QueueItem).where(QueueItem.id == job_id))
        await s.commit()
    if changed:
        JOBS_FINISHED.labels(kind, "failed").inc()
    return changed


async def reap_stale_jobs(stale_after_s: float) -> int:
    """Fail jobs whose worker stopped heartbeating (crashed, OOM-killed, node
    lost), and sweep expired cache entries and old rate-limit windows. Safe to
    run from every worker at once: DELETE ... RETURNING hands each stale row
    to exactly one caller."""
    cutoff = utcnow() - timedelta(seconds=stale_after_s)
    async with session_scope() as s:
        rows = (await s.execute(
            delete(QueueItem)
            .where(QueueItem.claimed_at.is_not(None), QueueItem.heartbeat_at < cutoff)
            .returning(QueueItem.id, QueueItem.kind)
        )).all()
        await s.execute(delete(MarketCacheEntry).where(MarketCacheEntry.expires_at < utcnow()))
        await s.execute(delete(RateLimitWindow).where(
            RateLimitWindow.window_start < utcnow() - timedelta(days=2)))
        await s.commit()
    n = 0
    for job_id, kind in rows:
        log.warning("job.reaped", job_id=job_id, kind=kind)
        n += await fail_job(kind, job_id,
                            "Interrupted: the worker running this job stopped responding.")
    return n
