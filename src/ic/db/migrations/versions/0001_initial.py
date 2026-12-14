"""initial schema (PostgreSQL): runs, backtests, job_events, job_queue,
market_cache, rate_limits

Revision ID: 0001
Revises:
Create Date: 2026-12-14
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "runs",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("ticker", sa.String(16), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("result", JSONB, nullable=True),
        sa.Column("usage", JSONB, nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("created_at", TS, nullable=False),
        sa.Column("started_at", TS, nullable=True),
        sa.Column("finished_at", TS, nullable=True),
    )
    op.create_index("ix_runs_kind", "runs", ["kind"])
    op.create_index("ix_runs_ticker", "runs", ["ticker"])
    op.create_index("ix_runs_status", "runs", ["status"])
    op.create_index("ix_runs_created_at", "runs", ["created_at"])

    op.create_table(
        "backtests",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("universe", JSONB, nullable=False),
        sa.Column("start_date", sa.String(10), nullable=False),
        sa.Column("end_date", sa.String(10), nullable=False),
        sa.Column("rebalance_freq", sa.String(16), nullable=False),
        sa.Column("progress", JSONB, nullable=True),
        sa.Column("metrics", JSONB, nullable=True),
        sa.Column("trades", JSONB, nullable=True),
        sa.Column("equity_curve", JSONB, nullable=True),
        sa.Column("usage", JSONB, nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("created_at", TS, nullable=False),
        sa.Column("started_at", TS, nullable=True),
        sa.Column("finished_at", TS, nullable=True),
    )
    op.create_index("ix_backtests_status", "backtests", ["status"])
    op.create_index("ix_backtests_created_at", "backtests", ["created_at"])

    op.create_table(
        "job_events",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("job_id", sa.String(36), nullable=False),
        sa.Column("event", sa.String(32), nullable=False),
        sa.Column("node", sa.String(64), nullable=True),
        sa.Column("data", JSONB, nullable=True),
        sa.Column("created_at", TS, nullable=False),
    )
    op.create_index("ix_job_events_job_id_id", "job_events", ["job_id", "id"])

    op.create_table(
        "job_queue",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("enqueued_at", TS, nullable=False),
        sa.Column("claimed_at", TS, nullable=True),
        sa.Column("worker_id", sa.String(128), nullable=True),
        sa.Column("heartbeat_at", TS, nullable=True),
    )
    op.create_index("ix_job_queue_pending", "job_queue", ["enqueued_at"],
                    postgresql_where=sa.text("claimed_at IS NULL"))

    # Cache and rate-limit counters are disposable: UNLOGGED skips the WAL.
    op.create_table(
        "market_cache",
        sa.Column("key", sa.Text(), primary_key=True),
        sa.Column("value", JSONB, nullable=False),
        sa.Column("expires_at", TS, nullable=False),
        prefixes=["UNLOGGED"],
    )
    op.create_index("ix_market_cache_expires_at", "market_cache", ["expires_at"])

    op.create_table(
        "rate_limits",
        sa.Column("key", sa.String(80), primary_key=True),
        sa.Column("window_start", TS, primary_key=True),
        sa.Column("count", sa.Integer(), nullable=False),
        prefixes=["UNLOGGED"],
    )


def downgrade() -> None:
    for table in ("rate_limits", "market_cache", "job_queue", "job_events", "backtests", "runs"):
        op.drop_table(table)
