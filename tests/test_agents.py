from ic.agents import run_committee, run_pipeline
from ic.config import get_settings


async def test_committee_runs_all_nodes_and_types_result(market):
    seen: list[str] = []

    async def hook(node, update):
        seen.append(node)

    r = await run_committee("TSLA", on_event=hook)
    assert set(seen) == {"fundamentals", "technicals", "sentiment", "macro",
                         "portfolio_manager", "risk_officer"}
    assert seen[-2:] == ["portfolio_manager", "risk_officer"]
    assert r.pm_decision.action == "BUY" and r.pm_decision.size_pct == 1.5
    assert r.risk.approved and r.final_action == "BUY" and r.final_decision == "BUY"
    assert r.inputs.indicators["last_close"] > 0
    assert r.inputs.headlines


async def test_hard_vol_veto_skips_llm(market, monkeypatch):
    monkeypatch.setenv("RISK_MAX_VOL", "0.01")
    get_settings.cache_clear()
    r = await run_committee("TSLA")
    assert r.risk.vetoed_by_rule and not r.risk.approved
    assert r.final_decision == "HOLD (risk veto)" and r.final_action == "HOLD"
    assert r.risk.verdict.startswith("VETO: realized 30d vol")


async def test_pipeline(market):
    seen: list[str] = []

    async def hook(node, update):
        seen.append(node)

    r = await run_pipeline("MSFT", on_event=hook)
    assert "committee.risk_officer" in seen and seen[-1] == "debate.judge"
    assert r.debate.bull_conviction == 70 and r.debate.bear_conviction == 55
    assert r.debate.final_decision == "BUY" and r.debate.judge.confidence == 60
