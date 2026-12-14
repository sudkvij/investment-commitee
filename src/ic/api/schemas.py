"""Request/response models."""
from __future__ import annotations

import re
from datetime import date, datetime
from typing import Annotated, Any, Generic, Literal, TypeVar

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from ic.domain import (
    BacktestMetrics,
    CommitteeResult,
    EquityPoint,
    JobStatus,
    PipelineResult,
    Trade,
)

T = TypeVar("T")

_TICKER_RE =re.compile(r"^[A-Z0-9][A-Z0-9.\-=^]{0,14}$")


def _ticker(v: str) -> str:
    v = v.strip().upper()
    if not _TICKER_RE.match(v):
        raise ValueError("invalid ticker symbol")
    return v


Ticker = Annotated[str, AfterValidator(_ticker)]


class RunCreate(BaseModel):
    ticker: Ticker = Field(examples=["TSLA"])


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    kind: Literal["committee", "pipeline"]
    ticker: str
    status: JobStatus
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None
    result: CommitteeResult | PipelineResult | None = None
    usage: dict[str, Any] | None = None


class RunSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    kind: str
    ticker: str
    status: JobStatus
    created_at: datetime
    finished_at: datetime | None


class Page(BaseModel, Generic[T]):
    items: list[T]
    limit: int
    offset: int


class BacktestCreate(BaseModel):
    universe: list[Ticker] = Field(min_length=1, max_length=20, examples=[["TSLA", "MSFT", "NVDA"]])
    start: date = Field(examples=["2026-01-01"])
    end: date = Field(examples=["2026-04-01"])
    rebalance_freq: Literal["W-FRI", "W-MON", "2W-FRI", "MS", "ME"] = "W-FRI"

    @model_validator(mode="after")
    def _check(self) -> BacktestCreate:
        if self.end <= self.start:
            raise ValueError("end must be after start")
        self.universe = list(dict.fromkeys(self.universe))
        return self


class BacktestOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    status: JobStatus
    universe: list[str]
    start_date: str
    end_date: str
    rebalance_freq: str
    progress: dict[str, Any] | None
    metrics: BacktestMetrics | None
    trades: list[Trade] | None
    equity_curve: list[EquityPoint] | None
    usage: dict[str, Any] | None
    error: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    caveats: list[str] = []


class BacktestSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    status: JobStatus
    universe: list[str]
    start_date: str
    end_date: str
    progress: dict[str, Any] | None
    created_at: datetime


class MarketSnapshot(BaseModel):
    ticker: str
    fundamentals: dict[str, Any]
    indicators: dict[str, Any]
    headlines: list[str]
