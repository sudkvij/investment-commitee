"""Turn the agents' strict text trailers into typed values.

The prompts keep the book's `KEY=value` trailer format; parsing takes the LAST
match so an earlier mention of e.g. "ACTION=BUY" in the prose can't win over
the actual trailer line.
"""
from __future__ import annotations

import re

from ic.domain import Action, JudgeVerdict, PMDecision

_ACTION_RE = re.compile(r"ACTION\s*=\s*(BUY|SELL|HOLD)", re.IGNORECASE)
_CONF_RE = re.compile(r"CONFIDENCE\s*=\s*(\d+)", re.IGNORECASE)
_SIZE_RE = re.compile(r"SIZE_PCT\s*=\s*([\d.]+)", re.IGNORECASE)
_VERDICT_RE = re.compile(r"VERDICT\s*=\s*(BUY|SELL|HOLD)", re.IGNORECASE)
_RATIONALE_RE = re.compile(r"RATIONALE\s*=\s*(.+)", re.IGNORECASE | re.DOTALL)


def _last(pattern: re.Pattern[str], text: str) -> str | None:
    matches = pattern.findall(text or "")
    return matches[-1] if matches else None


def _clamp_int(raw: str | None, lo: int = 0, hi: int = 100) -> int | None:
    if raw is None:
        return None
    return max(lo, min(hi, int(raw)))


def parse_pm_decision(thesis: str) -> PMDecision:
    action = (_last(_ACTION_RE, thesis) or "HOLD").upper()
    confidence = _clamp_int(_last(_CONF_RE, thesis)) or 0
    size_raw = _last(_SIZE_RE, thesis)
    try:
        size_pct = float(size_raw.rstrip(".")) if size_raw else 0.0
    except ValueError:
        size_pct = 0.0
    return PMDecision(action=action, confidence=confidence, size_pct=size_pct)  # type: ignore[arg-type]


def risk_rejected(verdict_text: str) -> bool:
    return "REJECTED" in (verdict_text or "").upper()


def parse_conviction(text: str, label: str) -> int | None:
    return _clamp_int(_last(re.compile(rf"{label}\s*=\s*(\d+)", re.IGNORECASE), text))


def parse_judge(text: str) -> JudgeVerdict:
    verdict: Action = (_last(_VERDICT_RE, text) or "HOLD").upper()  # type: ignore[assignment]
    rationale_m = _RATIONALE_RE.search(text or "")
    return JudgeVerdict(
        verdict=verdict,
        confidence=_clamp_int(_last(_CONF_RE, text)),
        rationale=rationale_m.group(1).strip() if rationale_m else "",
    )
