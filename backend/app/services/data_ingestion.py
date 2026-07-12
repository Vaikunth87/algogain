"""Data ingestion service for fetching and storing OHLCV data from exchanges."""

import asyncio
import logging
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import get_settings

settings = get_settings()
logger = logging.getLogger(__name__)

# Delta Exchange timeframe mapping: our label -> API resolution value
TIMEFRAME_MAP = {
    "1m": "1m",
    "5m": "5m",
    "15m": "15m",
    "30m": "30m",
    "1h": "1h",
    "4h": "4h",
    "1d": "1d",
}

# Max candles per API request (Delta Exchange limit)
MAX_CANDLES_PER_REQUEST = 500

# Seconds per timeframe (for pagination calculation)
TIMEFRAME_SECONDS = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}


async def fetch_candles_from_delta(
    pair: str,
    timeframe: str,
    start_ts: int,
    end_ts: int,
) -> list[dict]:
    """Fetch candles from Delta Exchange REST API."""
    resolution = TIMEFRAME_MAP.get(timeframe, timeframe)
    url = f"{settings.DELTA_EXCHANGE_BASE_URL}/v2/history/candles"
    params = {
        "resolution": resolution,
        "symbol": pair,
        "start": str(start_ts),
        "end": str(end_ts),
    }

    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.get(url, params=params, headers={"User-Agent": "Algogain/0.1"})
        response.raise_for_status()
        data = response.json()

    candles = []
    for c in data.get("result", []):
        candles.append({
            "time": c.get("time"),
            "open": c.get("open"),
            "high": c.get("high"),
            "low": c.get("low"),
            "close": c.get("close"),
            "volume": c.get("volume"),
        })

    return candles


async def upsert_candles(
    db: AsyncSession,
    exchange: str,
    pair: str,
    timeframe: str,
    candles: list[dict],
) -> int:
    """Upsert candles into the ohlcv table. Returns number of rows affected."""
    if not candles:
        return 0

    # Build batch upsert using ON CONFLICT
    values_list = []
    params = {}
    for i, c in enumerate(candles):
        ts = c["time"]
        # Delta returns epoch seconds
        if isinstance(ts, (int, float)):
            dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        else:
            dt = ts

        values_list.append(
            f"(:exchange_{i}, :pair_{i}, :tf_{i}, :time_{i}, :open_{i}, :high_{i}, :low_{i}, :close_{i}, :vol_{i})"
        )
        params[f"exchange_{i}"] = exchange
        params[f"pair_{i}"] = pair
        params[f"tf_{i}"] = timeframe
        params[f"time_{i}"] = dt
        params[f"open_{i}"] = float(c["open"]) if c["open"] else 0
        params[f"high_{i}"] = float(c["high"]) if c["high"] else 0
        params[f"low_{i}"] = float(c["low"]) if c["low"] else 0
        params[f"close_{i}"] = float(c["close"]) if c["close"] else 0
        params[f"vol_{i}"] = float(c["volume"]) if c["volume"] else 0

    values_sql = ", ".join(values_list)
    query = text(f"""
        INSERT INTO ohlcv (exchange, trading_pair, timeframe, open_time, open, high, low, close, volume)
        VALUES {values_sql}
        ON CONFLICT (exchange, trading_pair, timeframe, open_time)
        DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume
    """)

    await db.execute(query, params)
    await db.commit()
    return len(candles)


async def ingest_candles(
    exchange: str,
    pair: str,
    timeframe: str,
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
) -> int:
    """Fetch and store candles for a given pair and timeframe.

    Paginates through the API if the date range exceeds MAX_CANDLES_PER_REQUEST.
    Returns total number of candles ingested.
    """
    now = datetime.now(timezone.utc)
    if end_dt is None:
        end_dt = now
    if start_dt is None:
        # Default: fetch last 500 candles worth of data
        seconds = TIMEFRAME_SECONDS.get(timeframe, 3600)
        start_dt = end_dt - timedelta(seconds=seconds * MAX_CANDLES_PER_REQUEST)

    total_ingested = 0
    current_start = int(start_dt.timestamp())
    end_ts = int(end_dt.timestamp())
    tf_seconds = TIMEFRAME_SECONDS.get(timeframe, 3600)

    # Create a fresh engine+session for this task (avoids event loop conflicts with Celery)
    engine = create_async_engine(settings.DATABASE_URL, echo=False)
    task_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with task_session() as db:
        while current_start < end_ts:
            # Calculate chunk end (max 500 candles per request)
            chunk_end = min(current_start + (MAX_CANDLES_PER_REQUEST * tf_seconds), end_ts)

            try:
                if exchange == "coindcx":
                    candles = await fetch_candles_from_coindcx(pair, timeframe, current_start, chunk_end)
                else:
                    candles = await fetch_candles_from_delta(pair, timeframe, current_start, chunk_end)
                if candles:
                    count = await upsert_candles(db, exchange, pair, timeframe, candles)
                    total_ingested += count
                    logger.info(f"Ingested {count} candles for {pair} {timeframe} ({datetime.fromtimestamp(current_start, tz=timezone.utc).isoformat()})")
                else:
                    logger.info(f"No candles returned for {pair} {timeframe} chunk starting {current_start}")
            except httpx.HTTPStatusError as e:
                logger.error(f"HTTP error fetching {pair} {timeframe}: {e.response.status_code}")
                if e.response.status_code == 429:
                    # Rate limited - wait and retry
                    logger.warning("Rate limited, waiting 10 seconds...")
                    await asyncio.sleep(10)
                    continue
                raise
            except Exception as e:
                logger.error(f"Error ingesting {pair} {timeframe}: {e}")
                raise

            current_start = chunk_end
            # Small delay between requests to respect rate limits
            await asyncio.sleep(0.5)

    await engine.dispose()
    return total_ingested


async def find_gaps(
    db: AsyncSession,
    exchange: str,
    pair: str,
    timeframe: str,
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
    max_gaps: int = 200,
) -> list[tuple[datetime, datetime]]:
    """Find holes in stored candles: consecutive rows more than one bar apart.

    Returns (gap_start, gap_end) pairs — the missing span between two stored
    bars, exclusive of the bars themselves.
    """
    tf_seconds = TIMEFRAME_SECONDS.get(timeframe, 3600)
    conditions = ["exchange = :exchange", "trading_pair = :pair", "timeframe = :tf"]
    params: dict = {"exchange": exchange, "pair": pair, "tf": timeframe,
                    "step": tf_seconds, "lim": max_gaps}
    if start_dt is not None:
        conditions.append("open_time >= :start")
        params["start"] = start_dt
    if end_dt is not None:
        conditions.append("open_time <= :end")
        params["end"] = end_dt
    where = " AND ".join(conditions)

    result = await db.execute(
        text(f"""
            SELECT prev_time, open_time FROM (
                SELECT open_time,
                       LAG(open_time) OVER (ORDER BY open_time) AS prev_time
                FROM ohlcv
                WHERE {where}
            ) t
            WHERE prev_time IS NOT NULL
              AND open_time - prev_time > (:step * INTERVAL '1 second')
            ORDER BY prev_time
            LIMIT :lim
        """),
        params,
    )
    return [(row.prev_time, row.open_time) for row in result.fetchall()]


async def sync_pair(
    exchange: str,
    pair: str,
    timeframe: str,
    heal_gaps: bool = True,
    lookback_days: int | None = None,
) -> dict:
    """Append candles newer than the last stored bar, then heal any gaps.

    This is the nightly-archive workhorse: Delta only retains ~2.5 years of
    history, so anything we do not capture ages out of the API permanently.
    Returns a per-pair report of what was appended and healed.
    """
    engine = create_async_engine(settings.DATABASE_URL, echo=False)
    task_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    tf_seconds = TIMEFRAME_SECONDS.get(timeframe, 3600)
    report = {"appended": 0, "gaps_found": 0, "gaps_healed": 0, "candles_from_gaps": 0}

    try:
        async with task_session() as db:
            result = await db.execute(
                text("""
                    SELECT MAX(open_time) AS latest FROM ohlcv
                    WHERE exchange = :exchange AND trading_pair = :pair AND timeframe = :tf
                """),
                {"exchange": exchange, "pair": pair, "tf": timeframe},
            )
            latest = result.scalar()

        now = datetime.now(timezone.utc)
        if latest is None:
            # nothing stored yet: seed with the lookback window
            start_dt = now - timedelta(days=lookback_days or 30)
        else:
            if latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
            # re-fetch the last stored bar too: it may have been incomplete
            start_dt = latest - timedelta(seconds=tf_seconds)

        if start_dt < now:
            report["appended"] = await ingest_candles(exchange, pair, timeframe, start_dt, now)

        if heal_gaps:
            async with task_session() as db:
                gaps = await find_gaps(db, exchange, pair, timeframe)
            report["gaps_found"] = len(gaps)
            for gap_start, gap_end in gaps:
                if gap_start.tzinfo is None:
                    gap_start = gap_start.replace(tzinfo=timezone.utc)
                if gap_end.tzinfo is None:
                    gap_end = gap_end.replace(tzinfo=timezone.utc)
                try:
                    n = await ingest_candles(exchange, pair, timeframe, gap_start, gap_end)
                    if n:
                        report["gaps_healed"] += 1
                        report["candles_from_gaps"] += n
                except Exception as e:
                    logger.error(
                        f"Failed to heal gap {gap_start} -> {gap_end} "
                        f"for {exchange}:{pair} {timeframe}: {e}"
                    )
    finally:
        await engine.dispose()

    return report


async def backfill_pair(
    exchange: str,
    pair: str,
    timeframes: list[str] | None = None,
    days_back: int = 30,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict[str, int]:
    """Backfill historical data for a pair across multiple timeframes.

    If start_date/end_date (ISO strings) are provided they take priority over days_back.
    """
    if timeframes is None:
        timeframes = ["1h", "1d"]

    if start_date and end_date:
        start_dt = datetime.fromisoformat(start_date.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end_date.replace("Z", "+00:00"))
    else:
        end_dt = datetime.now(timezone.utc)
        start_dt = end_dt - timedelta(days=days_back)

    results = {}
    for tf in timeframes:
        count = await ingest_candles(exchange, pair, tf, start_dt, end_dt)
        results[tf] = count

    return results


async def fetch_candles_from_coindcx(
    pair: str,
    timeframe: str,
    start_ts: int,
    end_ts: int,
) -> list[dict]:
    """Fetch candles from CoinDCX REST API."""
    tf_map = {
        "1m": "1m", "5m": "5m", "15m": "15m", "30m": "30m",
        "1h": "1h", "4h": "4h", "1d": "1d",
    }
    interval = tf_map.get(timeframe, timeframe)

    url = f"{settings.COINDCX_BASE_URL}/market_data/candles"
    params = {
        "pair": pair,
        "interval": interval,
        "startTime": start_ts * 1000,
        "endTime": end_ts * 1000,
        "limit": 500,
    }

    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.get(url, params=params, headers={"User-Agent": "Algogain/0.1"})
        response.raise_for_status()
        data = response.json()

    candles = []
    for c in data:
        if isinstance(c, list) and len(c) >= 6:
            candles.append({
                "time": c[0] / 1000,  # ms to seconds
                "open": c[1],
                "high": c[2],
                "low": c[3],
                "close": c[4],
                "volume": c[5],
            })
        elif isinstance(c, dict):
            candles.append({
                "time": c.get("time", c.get("open_time", 0)),
                "open": c.get("open"),
                "high": c.get("high"),
                "low": c.get("low"),
                "close": c.get("close"),
                "volume": c.get("volume"),
            })

    return candles


async def fetch_delta_products() -> list[dict]:
    """Fetch available products/pairs from Delta Exchange."""
    url = f"{settings.DELTA_EXCHANGE_BASE_URL}/v2/products"
    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.get(url, headers={"User-Agent": "Algogain/0.1"})
        response.raise_for_status()
        data = response.json()

    products = []
    for p in data.get("result", []):
        product = {
            "symbol": p.get("symbol", ""),
            "description": p.get("description", ""),
            "product_type": p.get("product_type", ""),
            "underlying_asset": p.get("underlying_asset", {}).get("symbol", ""),
            "quoting_asset": p.get("quoting_asset", {}).get("symbol", ""),
            "state": p.get("state", ""),
            "tick_size": p.get("tick_size"),
            "contract_value": p.get("contract_value"),
        }
        if product["symbol"] and product["state"] == "live":
            products.append(product)

    return products
