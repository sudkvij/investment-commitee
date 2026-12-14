"""Deterministic synthetic market data (USE_FAKE_MARKET_DATA=true)."""
from __future__ import annotations

import hashlib
import math

import pandas as pd


def _seed(ticker: str) -> int:
    return int(hashlib.sha256(ticker.encode()).hexdigest()[:8], 16)


def fetch_fundamentals(ticker: str) -> dict:
    s = _seed(ticker)
    return {
        "trailingPE": 15 + s % 40,
        "forwardPE": 12 + s % 30,
        "priceToBook": round(1 + (s % 90) / 10, 2),
        "returnOnEquity": round((s % 30) / 100, 3),
        "profitMargins": round((s % 25) / 100, 3),
        "debtToEquity": 20 + s % 150,
        "currentRatio": round(0.8 + (s % 20) / 10, 2),
        "revenueGrowth": round((s % 40 - 10) / 100, 3),
        "earningsGrowth": round((s % 50 - 15) / 100, 3),
    }


def compute_indicators(ticker: str, period: str = "1y") -> dict:
    s = _seed(ticker)
    last = 50 + s % 400
    return {
        "last_close": float(last),
        "sma_50": float(last * 0.97),
        "sma_200": float(last * 0.9),
        "rsi_14": float(35 + s % 40),
        "vol_30d_annualized": 0.2 + (s % 30) / 100,  # 20%-49%: below the veto
    }


def fetch_news(ticker: str, n: int = 8) -> list[str]:
    return [f"[2026-01-0{i + 1}, Reuters] {ticker} headline {i + 1}" for i in range(min(n, 3))]


def fetch_macro_snapshot() -> dict:
    return {"vix": 16.5, "us_10y_yield_pct": 4.1, "spx_1m_return_pct": 1.2}


def fetch_price_history(ticker: str, start: str, end: str) -> list[list]:
    s = _seed(ticker)
    days = pd.bdate_range(start, end)
    base = 50 + s % 400
    return [
        [d.strftime("%Y-%m-%d"), round(base * (1 + 0.05 * math.sin(i / 7 + s % 10)), 4)]
        for i, d in enumerate(days)
    ]
