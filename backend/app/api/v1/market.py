import json
import logging
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.dependencies import get_current_user
from app.models.ohlcv import OHLCV
from app.models.user import User
from app.services.data_ingestion import fetch_delta_products
from app.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()
router = APIRouter()

# Simple in-memory cache for pairs (refreshed on request if stale)
_pairs_cache: dict[str, dict] = {}


@router.get("/pairs")
async def get_pairs(
    exchange: str = Query(default="delta_exchange"),
    current_user: User = Depends(get_current_user),
):
    """Fetch available trading pairs from exchange. Cached in memory."""
    if exchange == "delta_exchange":
        cache_key = "delta_exchange_pairs"
        if cache_key in _pairs_cache:
            return _pairs_cache[cache_key]

        try:
            products = await fetch_delta_products()
            result = {
                "exchange": exchange,
                "pairs": [p["symbol"] for p in products],
                "products": products,
            }
            _pairs_cache[cache_key] = result
            return result
        except Exception as e:
            logger.error(f"Failed to fetch pairs from Delta Exchange: {e}")
            # Return fallback static list
            return {
                "exchange": exchange,
                "pairs": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
                "products": [],
                "error": "Using cached fallback data",
            }

    if exchange == "coindcx":
        cache_key = "coindcx_pairs"
        if cache_key in _pairs_cache:
            return _pairs_cache[cache_key]

        try:
            from app.services.exchange.coindcx_client import CoinDCXClient
            client = CoinDCXClient()
            pairs = await client.get_pairs()
            result = {
                "exchange": exchange,
                "pairs": pairs,
                "products": [],
            }
            _pairs_cache[cache_key] = result
            return result
        except Exception as e:
            logger.error(f"Failed to fetch pairs from CoinDCX: {e}")
            return {
                "exchange": exchange,
                "pairs": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "MATICUSDT"],
                "products": [],
                "error": "Using fallback data",
            }

    raise HTTPException(status_code=400, detail=f"Unsupported exchange: {exchange}")


@router.get("/ohlcv")
async def get_ohlcv(
    exchange: str = Query(default="delta_exchange"),
    pair: str = Query(...),
    timeframe: str = Query(default="1h"),
    from_time: datetime = Query(alias="from"),
    to_time: datetime = Query(alias="to"),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Fetch OHLCV data from the database."""
    result = await db.execute(
        select(OHLCV)
        .where(
            OHLCV.exchange == exchange,
            OHLCV.trading_pair == pair,
            OHLCV.timeframe == timeframe,
            OHLCV.open_time >= from_time,
            OHLCV.open_time <= to_time,
        )
        .order_by(OHLCV.open_time)
    )
    rows = result.scalars().all()

    return {
        "exchange": exchange,
        "pair": pair,
        "timeframe": timeframe,
        "count": len(rows),
        "data": [
            {
                "time": int(row.open_time.timestamp()),
                "open": float(row.open),
                "high": float(row.high),
                "low": float(row.low),
                "close": float(row.close),
                "volume": float(row.volume),
            }
            for row in rows
        ],
    }


@router.get("/ohlcv/status")
async def get_ohlcv_status(
    exchange: str = Query(default="delta_exchange"),
    pair: str = Query(...),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Check what data is available for a given pair."""
    result = await db.execute(
        select(
            OHLCV.timeframe,
            func.count().label("count"),
            func.min(OHLCV.open_time).label("earliest"),
            func.max(OHLCV.open_time).label("latest"),
        )
        .where(OHLCV.exchange == exchange, OHLCV.trading_pair == pair)
        .group_by(OHLCV.timeframe)
    )
    rows = result.all()

    return {
        "exchange": exchange,
        "pair": pair,
        "timeframes": [
            {
                "timeframe": row.timeframe,
                "count": row.count,
                "earliest": row.earliest.isoformat() if row.earliest else None,
                "latest": row.latest.isoformat() if row.latest else None,
            }
            for row in rows
        ],
    }


@router.get("/health")
async def get_data_health(
    exchange: str = Query(default="delta_exchange"),
    pair: str = Query(...),
    timeframes: str = Query(default="1m,5m,1h,1d"),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Report archive completeness per timeframe: stored bars, expected bars,
    and the gaps (missing spans) currently in the data."""
    from app.services.data_ingestion import TIMEFRAME_SECONDS, find_gaps

    out = []
    for tf in [t.strip() for t in timeframes.split(",")]:
        result = await db.execute(
            select(
                func.count().label("count"),
                func.min(OHLCV.open_time).label("earliest"),
                func.max(OHLCV.open_time).label("latest"),
            ).where(
                OHLCV.exchange == exchange,
                OHLCV.trading_pair == pair,
                OHLCV.timeframe == tf,
            )
        )
        row = result.one()
        if not row.count:
            out.append({"timeframe": tf, "stored": 0, "gaps": []})
            continue

        tf_secs = TIMEFRAME_SECONDS.get(tf, 3600)
        span = (row.latest - row.earliest).total_seconds()
        expected = int(span / tf_secs) + 1
        gaps = await find_gaps(db, exchange, pair, tf)
        missing = expected - row.count

        out.append({
            "timeframe": tf,
            "stored": row.count,
            "expected": expected,
            "missing": missing,
            "completeness_pct": round(100 * row.count / expected, 3) if expected else 100.0,
            "earliest": row.earliest.isoformat(),
            "latest": row.latest.isoformat(),
            "gap_count": len(gaps),
            "gaps": [
                {"after": a.isoformat(), "before": b.isoformat(),
                 "missing_bars": int((b - a).total_seconds() / tf_secs) - 1}
                for a, b in gaps[:20]
            ],
        })

    return {"exchange": exchange, "pair": pair, "timeframes": out}


@router.post("/sync")
async def trigger_sync(
    exchange: str = Query(default="delta_exchange"),
    pairs: str = Query(default="BTCUSD"),
    timeframes: str = Query(default="1m,5m,1h,1d"),
    heal_gaps: bool = Query(default=True),
    current_user: User = Depends(get_current_user),
):
    """Run the archive sync now (append new candles + heal gaps).

    This is the same job Celery Beat runs nightly at 02:30 UTC.
    """
    from app.tasks.ingest import daily_sync

    pair_list = [p.strip() for p in pairs.split(",")]
    tf_list = [t.strip() for t in timeframes.split(",")]
    task = daily_sync.delay(exchange, pair_list, tf_list, heal_gaps)
    return {
        "message": f"Archive sync started for {pair_list} @ {tf_list}",
        "task_id": task.id,
    }


@router.post("/backfill")
async def trigger_backfill(
    pair: str = Query(...),
    exchange: str = Query(default="delta_exchange"),
    days_back: int = Query(default=30, ge=1, le=730),
    timeframes: str = Query(default="1h,1d"),
    start_date: str | None = Query(default=None, description="ISO date e.g. 2024-01-01"),
    end_date: str | None = Query(default=None, description="ISO date e.g. 2024-12-31"),
    current_user: User = Depends(get_current_user),
):
    """Trigger a background backfill of historical data for a pair.

    Use start_date + end_date for an explicit date range (e.g. full year 2024).
    Otherwise days_back from today is used.
    """
    from app.tasks.ingest import backfill_history

    tf_list = [t.strip() for t in timeframes.split(",")]
    valid_tfs = ["1m", "5m", "15m", "30m", "1h", "4h", "1d"]
    for tf in tf_list:
        if tf not in valid_tfs:
            raise HTTPException(status_code=400, detail=f"Invalid timeframe: {tf}. Valid: {valid_tfs}")

    # Validate date range if provided
    if bool(start_date) != bool(end_date):
        raise HTTPException(status_code=400, detail="Provide both start_date and end_date, or neither.")

    task = backfill_history.delay(pair, exchange, tf_list, days_back, start_date, end_date)

    date_range = f"{start_date} to {end_date}" if start_date else f"{days_back} days back"
    return {
        "message": f"Backfill started for {pair} on {exchange} ({date_range})",
        "task_id": task.id,
        "pair": pair,
        "timeframes": tf_list,
        "days_back": days_back,
        "start_date": start_date,
        "end_date": end_date,
    }


@router.get("/backfill/status/{task_id}")
async def backfill_status(
    task_id: str,
    current_user: User = Depends(get_current_user),
):
    """Check the status of a backfill task."""
    from app.tasks import celery_app

    result = celery_app.AsyncResult(task_id)
    response = {
        "task_id": task_id,
        "status": result.status,
    }
    if result.ready():
        if result.successful():
            response["result"] = result.result
        else:
            response["error"] = str(result.result)

    return response
