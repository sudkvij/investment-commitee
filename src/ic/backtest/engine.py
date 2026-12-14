"""Walk-forward backtest of the committee (framework backtest, NOT research grade).

Same caveats as the original `backtest.py`: the fetchers return *current* data,
so every decision uses live inputs; no point-in-time data, no LLM-cutoff
leakage control, no transaction costs.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import numpy as np
import pandas as pd

from ic.domain import BacktestMetrics, CommitteeResult, EquityPoint, PMDecision, Trade

CAVEATS = [
    "Framework backtest: every decision uses LIVE market data, not point-in-time snapshots.",
    "No control for LLM training-cutoff leakage; pick a window after every model's cutoff.",
    "No transaction costs, slippage or borrow costs.",
]

Decide = Callable[[str], Awaitable[CommitteeResult]]
Progress = Callable[[int, int, dict], Awaitable[None]]


def rebalance_dates(start: str, end: str, freq: str) -> pd.DatetimeIndex:
    return pd.date_range(start, end, freq=freq)


def count_decisions(universe: list[str], start: str, end: str, freq: str) -> int:
    return max(0, len(rebalance_dates(start, end, freq)) - 1) * len(universe)


def decision_from(result: CommitteeResult) -> PMDecision:
    """(ACTION, CONFIDENCE, SIZE_PCT), honouring a risk veto/rejection."""
    pm = result.pm_decision
    if not result.risk.approved:
        return PMDecision(action="HOLD", confidence=pm.confidence, size_pct=0.0)
    return pm


def _price_on_or_before(series: pd.Series, ts: pd.Timestamp) -> float | None:
    available = series[series.index <= ts]
    return float(available.iloc[-1]) if len(available) else None


async def walk_forward(
    universe: list[str],
    start: str,
    end: str,
    freq: str,
    *,
    decide: Decide,
    price_history: Callable[[str, str, str], Awaitable[list[list]]],
    on_progress: Progress | None = None,
    concurrency: int = 2,
) -> list[Trade]:
    dates = rebalance_dates(start, end, freq)
    prices: dict[str, pd.Series] = {}
    for t in universe:
        rows = await price_history(t, start, end)
        prices[t] = pd.Series(
            [p for _, p in rows], index=pd.to_datetime([d for d, _ in rows]), dtype=float
        )

    jobs = [(i, t) for i in range(len(dates) - 1) for t in universe]
    total = len(jobs)
    done = 0
    sem = asyncio.Semaphore(concurrency)
    lock = asyncio.Lock()

    async def one(i: int, ticker: str) -> Trade | None:
        nonlocal done
        decision_date, exit_date = dates[i], dates[i + 1]
        async with sem:
            result = await decide(ticker)
        d = decision_from(result)
        trade: Trade | None = None
        if d.action != "HOLD" and d.size_pct != 0.0:
            entry = _price_on_or_before(prices[ticker], decision_date)
            exit_ = _price_on_or_before(prices[ticker], exit_date)
            if entry is not None and exit_ is not None:
                trade = Trade(
                    decision_date=decision_date.strftime("%Y-%m-%d"),
                    ticker=ticker,
                    action=d.action,
                    size_pct=d.size_pct,
                    confidence=d.confidence,
                    entry_price=entry,
                    exit_date=exit_date.strftime("%Y-%m-%d"),
                    exit_price=exit_,
                )
        async with lock:
            done += 1
            if on_progress is not None:
                await on_progress(done, total, {
                    "ticker": ticker,
                    "decision_date": decision_date.strftime("%Y-%m-%d"),
                    "action": d.action,
                    "size_pct": d.size_pct,
                    "traded": trade is not None,
                })
        return trade

    results = await asyncio.gather(*(one(i, t) for i, t in jobs))
    trades = [t for t in results if t is not None]
    trades.sort(key=lambda t: (t.decision_date, t.ticker))
    return trades


def equity_curve(trades: list[Trade], start_nav: float = 1_000_000.0) -> pd.Series:
    if not trades:
        return pd.Series([start_nav])
    df = pd.DataFrame([{"exit_date": t.exit_date, "weighted_pnl": t.weighted_pnl} for t in trades])
    period_returns = df.groupby("exit_date")["weighted_pnl"].sum()
    return (1 + period_returns).cumprod() * start_nav


def compute_metrics(trades: list[Trade], curve: pd.Series, periods_per_year: float = 52.0) -> BacktestMetrics:
    hit = (sum(1 for t in trades if t.pnl_pct > 0) / len(trades)) if trades else None
    rets = curve.pct_change().dropna()
    if len(rets) == 0:
        return BacktestMetrics(trades=len(trades), hit_rate=hit, cumulative_return=0.0,
                               sharpe=None, max_drawdown=0.0, n_periods=0)
    std = rets.std()
    sharpe = float(rets.mean() / std * np.sqrt(periods_per_year)) if std and std > 0 else None
    return BacktestMetrics(
        trades=len(trades),
        hit_rate=hit,
        cumulative_return=float(curve.iloc[-1] / curve.iloc[0] - 1),
        sharpe=sharpe,
        max_drawdown=float((curve / curve.cummax() - 1).min()),
        n_periods=int(len(rets)),
    )


def curve_points(curve: pd.Series) -> list[EquityPoint]:
    return [EquityPoint(date=str(idx), nav=float(v)) for idx, v in curve.items()]
