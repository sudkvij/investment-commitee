"""yfinance fetchers (blocking). Ported from investment_committee.py / backtest.py.

Numerics stay in Python, not in prompts, so figures are auditable.
"""
from __future__ import annotations

import re

import yfinance as yf


class MarketDataError(RuntimeError):
    """The data source has no usable data for the request (not retried)."""


def fetch_fundamentals(ticker: str) -> dict:
    info = yf.Ticker(ticker).info or {}
    return {
        "trailingPE": info.get("trailingPE"),
        "forwardPE": info.get("forwardPE"),
        "priceToBook": info.get("priceToBook"),
        "returnOnEquity": info.get("returnOnEquity"),
        "profitMargins": info.get("profitMargins"),
        "debtToEquity": info.get("debtToEquity"),
        "currentRatio": info.get("currentRatio"),
        "revenueGrowth": info.get("revenueGrowth"),
        "earningsGrowth": info.get("earningsGrowth"),
    }


def compute_indicators(ticker: str, period: str = "1y") -> dict:
    df = yf.Ticker(ticker).history(period=period)
    if df is None or df.empty or "Close" not in df:
        raise MarketDataError(f"No price history for ticker {ticker!r}")
    close = df["Close"]
    sma_50 = close.rolling(50).mean().iloc[-1] if len(close) >= 50 else None
    sma_200 = close.rolling(200).mean().iloc[-1] if len(close) >= 200 else None
    delta = close.diff()
    gain = delta.clip(lower=0).rolling(14).mean()
    loss = (-delta.clip(upper=0)).rolling(14).mean()
    rsi = (100 - 100 / (1 + gain / loss)).iloc[-1]
    vol_30d = close.pct_change().rolling(30).std().iloc[-1] * (252**0.5)
    return {
        "last_close": float(close.iloc[-1]),
        "sma_50": float(sma_50) if sma_50 is not None else None,
        "sma_200": float(sma_200) if sma_200 is not None else None,
        "rsi_14": float(rsi),
        "vol_30d_annualized": float(vol_30d),
    }


def _is_about_company(title: str, ticker: str, short_name: str) -> bool:
    """True if the title names the ticker (word boundary) or a meaningful word
    of the company's short name — filters out market-wide articles."""
    title_text = title.lower()
    if re.search(rf"\b{re.escape(ticker.lower())}\b", title_text):
        return True
    for word in short_name.lower().split():
        word = word.rstrip(".,:")
        if len(word) >= 4 and word in title_text:
            return True
    return False


def fetch_news(ticker: str, n: int = 8) -> list[str]:
    """Up to n recent headlines primarily about `ticker`, formatted as
    '[date, publisher] title — first sentence'."""
    try:
        stock = yf.Ticker(ticker)
        short_name = (stock.info or {}).get("shortName", "") or ""
        items = stock.news or []
    except Exception:
        items, short_name = [], ""

    headlines: list[str] = []
    for it in items:
        content = it.get("content", it)
        title = content.get("title") or it.get("title")
        if not title or not _is_about_company(title, ticker, short_name):
            continue

        publisher = (content.get("provider") or {}).get("displayName", "")
        pub_date = content.get("pubDate") or ""
        if isinstance(pub_date, str) and "T" in pub_date:
            pub_date = pub_date.split("T", 1)[0]

        summary = content.get("summary") or content.get("description") or ""
        first_sentence = ""
        if summary:
            m = re.search(r"([^.!?]*[.!?])", summary.strip())
            first_sentence = m.group(1).strip() if m else summary.strip()[:200]

        meta_parts = [p for p in (pub_date, publisher) if p]
        meta = f"[{', '.join(meta_parts)}] " if meta_parts else ""
        line = f"{meta}{title}"
        if first_sentence:
            line += f" — {first_sentence}"
        headlines.append(line)
        if len(headlines) >= n:
            break
    return headlines


def fetch_macro_snapshot() -> dict:
    vix = yf.Ticker("^VIX").history(period="5d")["Close"].iloc[-1]
    tnx = yf.Ticker("^TNX").history(period="5d")["Close"].iloc[-1]
    spx = yf.Ticker("^GSPC").history(period="1mo")["Close"]
    spx_1m_return = (spx.iloc[-1] / spx.iloc[0] - 1) * 100
    return {
        "vix": float(vix),
        "us_10y_yield_pct": float(tnx),
        "spx_1m_return_pct": float(spx_1m_return),
    }


def fetch_price_history(ticker: str, start: str, end: str) -> list[list]:
    """Daily closes as [[YYYY-MM-DD, close], ...] (timezone stripped)."""
    df = yf.Ticker(ticker).history(start=start, end=end)
    if df is None or df.empty:
        raise MarketDataError(f"No price history for {ticker!r} between {start} and {end}")
    return [[ts.strftime("%Y-%m-%d"), float(v)] for ts, v in df["Close"].items()]
