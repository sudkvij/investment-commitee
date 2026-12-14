"""Stage 2 — Adversarial Debate on top of the committee (LangGraph).

Bull and Bear run in parallel on DIFFERENT model families (correlated errors
otherwise collapse the debate), both feed the Devil's Advocate, who feeds the Judge.
"""
from __future__ import annotations

from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph

from ic.agents import prompts
from ic.agents.committee import EventHook, run_committee
from ic.agents.parsing import parse_conviction, parse_judge
from ic.domain import DebateResult, PipelineResult
from ic.llm import ask


class DebateState(TypedDict, total=False):
    ticker: str
    committee_thesis: str
    committee_decision: str
    bull_case: str
    bear_case: str
    devil_critique: str
    judge_verdict: str
    final_decision: str


def _seed_msg(state: DebateState) -> str:
    return (
        f"Ticker: {state['ticker']}\n"
        f"Committee thesis:\n{state['committee_thesis']}\n"
        f"Committee decision: {state['committee_decision']}"
    )


async def bull_node(state: DebateState) -> dict:
    return {"bull_case": await ask("bull", prompts.BULL, _seed_msg(state))}


async def bear_node(state: DebateState) -> dict:
    return {"bear_case": await ask("bear", prompts.BEAR, _seed_msg(state))}


async def devil_advocate(state: DebateState) -> dict:
    msg = f"BULL case:\n{state['bull_case']}\n\nBEAR case:\n{state['bear_case']}"
    return {"devil_critique": await ask("devil", prompts.DEVIL, msg)}


async def judge_node(state: DebateState) -> dict:
    msg = (
        f"Committee prior: {state['committee_decision']}\n\n"
        f"BULL case:\n{state['bull_case']}\n\n"
        f"BEAR case:\n{state['bear_case']}\n\n"
        f"Devil's critique:\n{state['devil_critique']}"
    )
    verdict = await ask("judge", prompts.JUDGE, msg)
    return {"judge_verdict": verdict, "final_decision": parse_judge(verdict).verdict}


def build_debate():
    g = StateGraph(DebateState)
    g.add_node("bull", bull_node)
    g.add_node("bear", bear_node)
    g.add_node("devil", devil_advocate)
    g.add_node("judge", judge_node)
    g.add_edge(START, "bull")
    g.add_edge(START, "bear")
    g.add_edge("bull", "devil")
    g.add_edge("bear", "devil")
    g.add_edge("devil", "judge")
    g.add_edge("judge", END)
    return g.compile()


_graph = None


def debate_graph():
    global _graph
    if _graph is None:
        _graph = build_debate()
    return _graph


async def run_pipeline(ticker: str, on_event: EventHook | None = None) -> PipelineResult:
    """Committee first, then the debate seeded with the committee's thesis."""

    def prefixed(stage: str) -> EventHook | None:
        if on_event is None:
            return None

        async def hook(node: str, update: dict[str, Any]) -> None:
            await on_event(f"{stage}.{node}", update)

        return hook

    committee = await run_committee(ticker, on_event=prefixed("committee"))
    state: DebateState = {
        "ticker": ticker,
        "committee_thesis": committee.pm_thesis,
        "committee_decision": committee.final_decision,
    }
    hook = prefixed("debate")
    async for chunk in debate_graph().astream(state, stream_mode="updates"):
        for node, update in chunk.items():
            if not update:
                continue
            state.update(update)
            if hook is not None:
                await hook(node, update)

    judge = parse_judge(state.get("judge_verdict", ""))
    debate = DebateResult(
        bull_case=state.get("bull_case", ""),
        bull_conviction=parse_conviction(state.get("bull_case", ""), "BULL_CONVICTION"),
        bear_case=state.get("bear_case", ""),
        bear_conviction=parse_conviction(state.get("bear_case", ""), "BEAR_CONVICTION"),
        devil_critique=state.get("devil_critique", ""),
        judge_verdict=state.get("judge_verdict", ""),
        judge=judge,
        final_decision=judge.verdict,
    )
    return PipelineResult(committee=committee, debate=debate)
