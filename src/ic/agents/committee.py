"""Stage 1 — Hierarchical Investment Committee (LangGraph).

START fans out to four specialists (parallel) -> Portfolio Manager -> Risk Officer.
Same roles, prompts and rules as `investment_committee.py`, made async, with
market data cached and each analyst's raw inputs kept for auditability.
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph

from ic.agents import prompts
from ic.agents.parsing import parse_pm_decision, risk_rejected
from ic.config import get_settings
from ic.domain import (
    AnalystReports,
    CommitteeResult,
    MarketInputs,
    RiskReview,
)
from ic.llm import ask
from ic.market import get_market

EventHook = Callable[[str, dict[str, Any]], Awaitable[None]]


class CommitteeState(TypedDict, total=False):
    ticker: str
    fundamentals_data: dict
    indicators_data: dict
    headlines: list[str]
    macro_data: dict
    fundamentals_report: str
    technicals_report: str
    sentiment_report: str
    macro_report: str
    pm_thesis: str
    risk_verdict: str
    risk_vetoed: bool
    realized_vol: float | None
    final_decision: str


async def fundamentals_analyst(state: CommitteeState) -> dict:
    data = await get_market().fundamentals(state["ticker"])
    report = await ask("specialist", prompts.FUNDAMENTALS, f"Ticker: {state['ticker']}\nRatios: {data}")
    return {"fundamentals_report": report, "fundamentals_data": data}


async def technicals_analyst(state: CommitteeState) -> dict:
    ind = await get_market().indicators(state["ticker"])
    report = await ask("specialist", prompts.TECHNICALS, f"Ticker: {state['ticker']}\nIndicators: {ind}")
    return {"technicals_report": report, "indicators_data": ind}


async def sentiment_analyst(state: CommitteeState) -> dict:
    headlines = await get_market().news(state["ticker"])
    body = "\n- ".join(headlines) if headlines else "(no headlines available)"
    report = await ask("sentiment", prompts.SENTIMENT, f"Ticker: {state['ticker']}\nHeadlines:\n- {body}")
    return {"sentiment_report": report, "headlines": headlines}


async def macro_analyst(state: CommitteeState) -> dict:
    macro = await get_market().macro()
    report = await ask("specialist", prompts.MACRO, f"Macro snapshot: {macro}")
    return {"macro_report": report, "macro_data": macro}


async def portfolio_manager(state: CommitteeState) -> dict:
    msg = (
        f"Ticker: {state['ticker']}\n\n"
        f"--- Fundamentals ---\n{state['fundamentals_report']}\n\n"
        f"--- Technicals ---\n{state['technicals_report']}\n\n"
        f"--- Sentiment ---\n{state['sentiment_report']}\n\n"
        f"--- Macro ---\n{state['macro_report']}"
    )
    return {"pm_thesis": await ask("reasoning", prompts.PORTFOLIO_MANAGER, msg)}


async def risk_officer(state: CommitteeState) -> dict:
    s = get_settings()
    ind = await get_market().indicators(state["ticker"])
    vol = ind.get("vol_30d_annualized")

    # Hard, deterministic rule — checked before any LLM call.
    if vol is not None and vol > s.risk_max_vol:
        return {
            "risk_verdict": f"VETO: realized 30d vol {vol:.1%} exceeds {s.risk_max_vol:.0%} ceiling.",
            "risk_vetoed": True,
            "realized_vol": vol,
            "final_decision": "HOLD (risk veto)",
        }

    vol_txt = f"{vol:.1%}" if vol is not None else "n/a"
    verdict = await ask(
        "reasoning",
        prompts.risk_officer(s),
        f"PM thesis:\n{state['pm_thesis']}\n\nRealized 30d vol (ann.): {vol_txt}",
    )
    final = (
        "HOLD (risk rejected)"
        if risk_rejected(verdict)
        else parse_pm_decision(state["pm_thesis"]).action
    )
    return {"risk_verdict": verdict, "risk_vetoed": False, "realized_vol": vol, "final_decision": final}


def build_committee():
    g = StateGraph(CommitteeState)
    g.add_node("fundamentals", fundamentals_analyst)
    g.add_node("technicals", technicals_analyst)
    g.add_node("sentiment", sentiment_analyst)
    g.add_node("macro", macro_analyst)
    g.add_node("portfolio_manager", portfolio_manager)
    g.add_node("risk_officer", risk_officer)
    for analyst in ("fundamentals", "technicals", "sentiment", "macro"):
        g.add_edge(START, analyst)
        g.add_edge(analyst, "portfolio_manager")
    g.add_edge("portfolio_manager", "risk_officer")
    g.add_edge("risk_officer", END)
    return g.compile()


_graph = None


def committee_graph():
    global _graph
    if _graph is None:
        _graph = build_committee()
    return _graph


def to_result(state: CommitteeState) -> CommitteeResult:
    thesis = state.get("pm_thesis", "")
    verdict = state.get("risk_verdict", "")
    vetoed = bool(state.get("risk_vetoed"))
    approved = not vetoed and not risk_rejected(verdict)
    pm = parse_pm_decision(thesis)
    return CommitteeResult(
        ticker=state["ticker"],
        reports=AnalystReports(
            fundamentals=state.get("fundamentals_report", ""),
            technicals=state.get("technicals_report", ""),
            sentiment=state.get("sentiment_report", ""),
            macro=state.get("macro_report", ""),
        ),
        inputs=MarketInputs(
            fundamentals=state.get("fundamentals_data", {}),
            indicators=state.get("indicators_data", {}),
            headlines=state.get("headlines", []),
            macro=state.get("macro_data", {}),
        ),
        pm_thesis=thesis,
        pm_decision=pm,
        risk=RiskReview(
            approved=approved,
            vetoed_by_rule=vetoed,
            realized_vol_30d=state.get("realized_vol"),
            verdict=verdict,
        ),
        final_decision=state.get("final_decision", "HOLD"),
        final_action=pm.action if approved else "HOLD",
    )


async def run_committee(ticker: str, on_event: EventHook | None = None) -> CommitteeResult:
    """Run the committee, calling `on_event(node, update)` as each node finishes."""
    state: CommitteeState = {"ticker": ticker}
    async for chunk in committee_graph().astream(state, stream_mode="updates"):
        for node, update in chunk.items():
            if not update:
                continue
            state.update(update)
            if on_event is not None:
                await on_event(node, update)
    return to_result(state)
