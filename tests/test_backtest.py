import pandas as pd

from ic.agents import run_committee
from ic.backtest import engine as bt
from ic.domain import Trade


def _trade(action, entry, exit_, size=2.0, d="2026-01-09"):
    return Trade(decision_date="2026-01-02", ticker="X", action=action, size_pct=size,
                 confidence=60, entry_price=entry, exit_date=d, exit_price=exit_)


def test_pnl_signs():
    assert _trade("BUY", 100, 110).pnl_pct == 0.10000000000000009
    assert round(_trade("SELL", 100, 110).pnl_pct, 6) == -0.1


def test_metrics_curve():
    trades = [_trade("BUY", 100, 110, d="2026-01-09"), _trade("BUY", 100, 95, d="2026-01-16")]
    curve = bt.equity_curve(trades)
    m = bt.compute_metrics(trades, curve)
    assert m.trades == 2 and m.hit_rate == 0.5 and m.n_periods == 1
    assert m.max_drawdown < 0


def test_metrics_empty():
    m = bt.compute_metrics([], bt.equity_curve([]))
    assert m.trades == 0 and m.sharpe is None and m.hit_rate is None


def test_count_decisions():
    # Fridays in Jan 2026: 2, 9, 16, 23, 30 -> 4 holding periods x 2 tickers
    assert bt.count_decisions(["A", "B"], "2026-01-01", "2026-01-31", "W-FRI") == 8


async def test_walk_forward_end_to_end(market):
    progress = []

    async def on_progress(done, total, info):
        progress.append((done, total))

    trades = await bt.walk_forward(["TSLA", "MSFT"], "2026-01-01", "2026-01-31", "W-FRI",
                                   decide=run_committee, price_history=market.price_history,
                                   on_progress=on_progress)
    assert progress[-1] == (8, 8)
    assert len(trades) == 8  # fake PM always BUYs 1.5%
    assert all(pd.Timestamp(t.exit_date) > pd.Timestamp(t.decision_date) for t in trades)
