"""Prometheus metrics (per process: API exposes /metrics, workers optionally
serve their own on WORKER_METRICS_PORT)."""
from __future__ import annotations

from prometheus_client import Counter, Histogram

HTTP_REQUESTS = Counter(
    "ic_http_requests_total", "HTTP requests", ["method", "route", "status"]
)
HTTP_LATENCY = Histogram(
    "ic_http_request_duration_seconds", "HTTP request latency", ["method", "route"]
)
JOBS_SUBMITTED = Counter("ic_jobs_submitted_total", "Jobs submitted", ["kind"])
JOBS_FINISHED = Counter("ic_jobs_finished_total", "Jobs finished", ["kind", "status"])
JOB_DURATION = Histogram(
    "ic_job_duration_seconds", "Job wall-clock duration", ["kind"],
    buckets=(5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600),
)
LLM_TOKENS = Counter("ic_llm_tokens_total", "LLM tokens used", ["model", "direction"])
