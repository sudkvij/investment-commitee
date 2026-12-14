from ic.agents.parsing import parse_conviction, parse_judge, parse_pm_decision, risk_rejected


def test_pm_trailer_parsed():
    d = parse_pm_decision("Thesis...\nACTION=BUY; CONFIDENCE=72; SIZE_PCT=2.5")
    assert (d.action, d.confidence, d.size_pct) == ("BUY", 72, 2.5)


def test_pm_uses_last_trailer_not_prose_mention():
    text = "Earlier I considered ACTION=SELL but...\nACTION = hold; CONFIDENCE = 40; SIZE_PCT = 0.0"
    d = parse_pm_decision(text)
    assert (d.action, d.confidence, d.size_pct) == ("HOLD", 40, 0.0)


def test_pm_missing_trailer_defaults_to_hold():
    d = parse_pm_decision("no trailer at all")
    assert (d.action, d.confidence, d.size_pct) == ("HOLD", 0, 0.0)


def test_confidence_clamped():
    assert parse_pm_decision("ACTION=BUY; CONFIDENCE=250; SIZE_PCT=1").confidence == 100


def test_risk_rejected():
    assert risk_rejected("VERDICT=REJECTED; REASON=too big")
    assert not risk_rejected("VERDICT=APPROVED; REASON=fine")


def test_judge():
    j = parse_judge("VERDICT=SELL\nCONFIDENCE=61\nRATIONALE=Bear had better evidence.")
    assert (j.verdict, j.confidence, j.rationale) == ("SELL", 61, "Bear had better evidence.")


def test_conviction():
    assert parse_conviction("blah\nBULL_CONVICTION=80", "BULL_CONVICTION") == 80
    assert parse_conviction("none", "BEAR_CONVICTION") is None
