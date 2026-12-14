"""Typed domain models shared by agents, jobs, storage and the API."""
from __future__ import annotations

import math
from typing import Any, Literal

from pydantic import BaseModel, Field

Action = Literal["BUY", "HOLD", "SELL"]
JobStatus = Literal["queued", "running", "succeeded", "failed"]
TERMINAL_STATUSES: frozenset[str] = frozenset({"succeeded", "failed"})


def clean_json(value: Any) -> Any:
    """Make a value strictly JSON-safe: NaN/inf -> None, numpy scalars -> Python."""
    if isinstance(value, dict):
        return {str(k): clean_json(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [clean_json(v) for v in value]
    if hasattr(value, "item") and not isinstance(value, str | bytes):  # numpy scalar
        try:
            value = value.item()
        except (TypeError, ValueError):
            pass
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    return value


# --- Committee ----------------------------------------------------------------
class PMDecision(BaseModel):
    action: Action
    confidence: int = Field(ge=0, le=100)
    size_pct: float = Field(ge=0)


class RiskReview(BaseModel):
    approved: bool
    vetoed_by_rule: bool
    realized_vol_30d: float | None
    verdict: str


class AnalystReports(BaseModel):
    fundamentals: str
    technicals: str
    sentiment: str
    macro: str


class MarketInputs(BaseModel):
    """The exact data each analyst saw — kept for auditability."""

    fundamentals: dict[str, Any]
    indicators: dict[str, Any]
    headlines: list[str]
    macro: dict[str, Any]


class CommitteeResult(BaseModel):
    ticker: str
    reports: AnalystReports
    inputs: MarketInputs
    pm_thesis: str
    pm_decision: PMDecision
    risk: RiskReview
    final_decision: str  # human-readable, e.g. "BUY" or "HOLD (risk veto)"
    final_action: Action


# --- Debate ---------------------------------------------------------------------
class JudgeVerdict(BaseModel):
    verdict: Action
    confidence: int | None
    rationale: str


class DebateResult(BaseModel):
    bull_case: str
    bull_conviction: int | None
    bear_case: str
    bear_conviction: int | None
    devil_critique: str
    judge_verdict: str
    judge: JudgeVerdict
    final_decision: Action


class PipelineResult(BaseModel):
    committee: CommitteeResult
    debate: DebateResult


# --- Backtest ---------------------------------------------------------------------
class Trade(BaseModel):
    decision_date: str
    ticker: str
    action: Literal["BUY", "SELL"]
    size_pct: float
    confidence: int
    entry_price: float
    exit_date: str
    exit_price: float

    @property
    def pnl_pct(self) -> float:
        sign = 1 if self.action == "BUY" else -1
        return sign * (self.exit_price / self.entry_price - 1)

    @property
    def weighted_pnl(self) -> float:
        return (self.size_pct / 100.0) * self.pnl_pct


class BacktestMetrics(BaseModel):
    trades: int
    hit_rate: float | None
    cumulative_return: float
    sharpe: float | None
    max_drawdown: float
    n_periods: int


class EquityPoint(BaseModel):
    date: str
    nav: float
