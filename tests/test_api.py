import asyncio


async def _wait(client, path, limit_s=30.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + limit_s
    while loop.time() < deadline:
        body = (await client.get(path)).json()
        if body["status"] in ("succeeded", "failed"):
            return body
        await asyncio.sleep(0.1)
    raise AssertionError(f"{path} did not finish")


async def test_health(client):
    assert (await client.get("/healthz")).json()["status"] == "ok"
    r = await client.get("/readyz")
    body = r.json()
    assert r.status_code == 200, body
    assert body["checks"]["database"] == "ok" and body["checks"]["listener"] == "ok"
    assert body["checks"]["worker"].startswith("ok (in-process")


async def test_auth_required(client):
    r = await client.get("/v1/runs", headers={"X-API-Key": "wrong"})
    assert r.status_code == 401


async def test_ticker_validation(client):
    r = await client.post("/v1/committee/runs", json={"ticker": "bad ticker!"})
    assert r.status_code == 422


async def test_committee_run_lifecycle_and_sse(client):
    r = await client.post("/v1/committee/runs", json={"ticker": "tsla"})
    assert r.status_code == 202
    run = r.json()
    assert run["status"] == "queued" and run["ticker"] == "TSLA"

    body = await _wait(client, f"/v1/runs/{run['id']}")
    assert body["status"] == "succeeded", body["error"]
    assert body["result"]["final_action"] == "BUY"
    assert body["result"]["pm_decision"] == {"action": "BUY", "confidence": 65, "size_pct": 1.5}
    assert body["usage"]["fake-reasoning"]["total_tokens"] == 300  # PM + risk

    sse = await client.get(f"/v1/runs/{run['id']}/events")
    assert sse.headers["content-type"].startswith("text/event-stream")
    events = [ln.split(": ", 1)[1] for ln in sse.text.splitlines() if ln.startswith("event: ")]
    assert events[0] == "started" and events[-2:] == ["completed", "end"]
    assert events.count("node_completed") == 6

    # Resume after the last event id: only the end marker remains.
    last_id = max(int(ln[4:]) for ln in sse.text.splitlines() if ln.startswith("id: "))
    resumed = await client.get(f"/v1/runs/{run['id']}/events",
                               headers={"Last-Event-ID": str(last_id)})
    assert "event: node_completed" not in resumed.text and "event: end" in resumed.text

    listing = (await client.get("/v1/runs", params={"ticker": "TSLA"})).json()
    assert any(i["id"] == run["id"] for i in listing["items"])


async def test_pipeline_run(client):
    run = (await client.post("/v1/pipeline/runs", json={"ticker": "NVDA"})).json()
    body = await _wait(client, f"/v1/runs/{run['id']}")
    assert body["status"] == "succeeded", body["error"]
    assert body["result"]["debate"]["final_decision"] == "BUY"
    assert body["result"]["committee"]["ticker"] == "NVDA"


async def test_run_not_found(client):
    assert (await client.get("/v1/runs/nope")).status_code == 404


async def test_backtest_lifecycle(client):
    r = await client.post("/v1/backtests", json={
        "universe": ["TSLA", "MSFT"], "start": "2026-01-01", "end": "2026-01-31"})
    assert r.status_code == 202, r.text
    bt = r.json()
    assert bt["progress"] == {"done": 0, "total": 8}
    body = await _wait(client, f"/v1/backtests/{bt['id']}", limit_s=60)
    assert body["status"] == "succeeded", body["error"]
    assert body["metrics"]["trades"] == 8 and len(body["trades"]) == 8
    assert body["progress"] == {"done": 8, "total": 8}
    assert body["caveats"]


async def test_backtest_spend_guard(client):
    r = await client.post("/v1/backtests", json={
        "universe": ["A", "B", "C"], "start": "2025-01-01", "end": "2026-01-01"})
    assert r.status_code == 422 and "BACKTEST_MAX_DECISIONS" in r.json()["detail"]


async def test_market_snapshot(client):
    body = (await client.get("/v1/market/aapl")).json()
    assert body["ticker"] == "AAPL" and "rsi_14" in body["indicators"]
    assert "vix" in (await client.get("/v1/market/macro")).json()


async def test_metrics_endpoint(client):
    await client.get("/healthz")
    assert "ic_http_requests_total" in (await client.get("/metrics")).text
