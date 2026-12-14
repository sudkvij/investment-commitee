from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Path, status

from ic.api.deps import require_api_key
from ic.api.schemas import MarketSnapshot, _ticker
from ic.market import MarketDataError, get_market

router = APIRouter(prefix="/v1/market", tags=["market"], dependencies=[Depends(require_api_key)])


@router.get("/macro", summary="Macro snapshot the macro analyst sees (cached)")
async def macro() -> dict:
    return await get_market().macro()


@router.get("/{ticker}", response_model=MarketSnapshot,
            summary="Raw inputs the analysts see for a ticker (cached)")
async def snapshot(ticker: str = Path(max_length=16)) -> MarketSnapshot:
    try:
        t = _ticker(ticker)
    except ValueError as e:
        raise HTTPException(422, str(e)) from e
    m = get_market()
    try:
        indicators = await m.indicators(t)
    except MarketDataError as e:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(e)) from e
    return MarketSnapshot(ticker=t, fundamentals=await m.fundamentals(t),
                          indicators=indicators, headlines=await m.news(t))
