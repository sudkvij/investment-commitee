from __future__ import annotations

from fastapi import APIRouter, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from ic import __version__
from ic.db import session_scope
from ic.jobs.queue import queue_depth

router = APIRouter(tags=["ops"])


@router.get("/healthz", summary="Liveness")
async def healthz() -> dict:
    return {"status": "ok", "version": __version__}


@router.get("/readyz", summary="Readiness: database and LISTEN connection")
async def readyz(request: Request, response: Response) -> dict:
    checks: dict[str, str] = {}
    depth: dict[str, int] | None = None
    try:
        async with session_scope() as s:
            await s.execute(text("SELECT 1"))
        checks["database"] = "ok"
        depth = await queue_depth()
    except Exception as e:  # noqa: BLE001
        checks["database"] = f"error: {type(e).__name__}"
    # Degraded but serving: without LISTEN, streams and workers fall back to polling.
    checks["listener"] = "ok" if request.app.state.listener.connected else "degraded (polling)"
    worker = request.app.state.worker
    checks["worker"] = (f"ok (in-process, {worker.active_jobs} active)" if worker
                        else "ok (external: ic worker)")
    ready = checks["database"] == "ok"
    if not ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {"status": "ready" if ready else "not_ready", "checks": checks, "queue": depth}


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
