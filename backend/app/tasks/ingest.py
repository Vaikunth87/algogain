"""Celery tasks for data ingestion from exchanges."""

import asyncio
import logging

from app.tasks import celery_app
from app.services.data_ingestion import ingest_candles, backfill_pair, sync_pair

logger = logging.getLogger(__name__)

# Default pairs to ingest data for
DEFAULT_PAIRS = {
    "delta_exchange": ["BTCUSD", "ETHUSD"],
    "coindcx": ["BTCUSDT", "ETHUSDT"],
}

# Timeframes kept in the permanent archive. Delta only serves ~2.5 years of
# history, so bars we do not capture age out of the API for good.
ARCHIVE_TIMEFRAMES = ["1m", "5m", "30m", "1h", "1d"]


def _run_async(coro):
    """Run an async function from a sync Celery task."""
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


@celery_app.task(name="ingest.fetch_latest_candles")
def fetch_latest_candles(timeframe: str = "1h", exchange: str | None = None, pairs: list[str] | None = None):
    """Fetch the latest candles for all active pairs at a given timeframe."""
    results = {}

    exchanges = [exchange] if exchange else list(DEFAULT_PAIRS.keys())
    for exch in exchanges:
        exch_pairs = pairs if pairs else DEFAULT_PAIRS.get(exch, [])
        for pair in exch_pairs:
            try:
                count = _run_async(ingest_candles(exch, pair, timeframe))
                results[f"{exch}:{pair}"] = count
                logger.info(f"Fetched {count} candles for {exch}:{pair} @ {timeframe}")
            except Exception as e:
                logger.error(f"Failed to fetch candles for {exch}:{pair} @ {timeframe}: {e}")
                results[f"{exch}:{pair}"] = f"error: {str(e)}"

    return results


@celery_app.task(name="ingest.daily_sync")
def daily_sync(
    exchange: str = "delta_exchange",
    pairs: list[str] | None = None,
    timeframes: list[str] | None = None,
    heal_gaps: bool = True,
):
    """Nightly archive job: append new candles and heal any gaps.

    Runs per (pair, timeframe): fetches everything newer than the last stored
    bar, then scans for holes and refetches them. Delta Exchange retains only
    ~2.5 years of history, so this is what turns that rolling window into a
    permanent archive.
    """
    pairs = pairs or DEFAULT_PAIRS.get(exchange, [])
    timeframes = timeframes or ARCHIVE_TIMEFRAMES
    report: dict = {}

    for pair in pairs:
        for tf in timeframes:
            key = f"{exchange}:{pair}:{tf}"
            try:
                result = _run_async(sync_pair(exchange, pair, tf, heal_gaps=heal_gaps))
                report[key] = result
                logger.info(
                    f"Sync {key}: +{result['appended']} new, "
                    f"{result['gaps_found']} gap(s) found, "
                    f"{result['gaps_healed']} healed "
                    f"(+{result['candles_from_gaps']} candles)"
                )
            except Exception as e:
                logger.error(f"Sync failed for {key}: {e}")
                report[key] = {"error": str(e)}

    total_new = sum(r.get("appended", 0) for r in report.values() if isinstance(r, dict))
    total_healed = sum(
        r.get("candles_from_gaps", 0) for r in report.values() if isinstance(r, dict)
    )
    logger.info(
        f"Daily sync complete: {total_new} new candles, "
        f"{total_healed} recovered from gaps across {len(report)} series"
    )
    return report


@celery_app.task(name="ingest.backfill_history")
def backfill_history(
    pair: str,
    exchange: str = "delta_exchange",
    timeframes: list[str] | None = None,
    days_back: int = 30,
    start_date: str | None = None,
    end_date: str | None = None,
):
    """Backfill historical data for a specific pair. Triggered on demand.

    Pass start_date/end_date (ISO strings, e.g. "2024-01-01") for an explicit date range
    instead of days_back.
    """
    if timeframes is None:
        timeframes = ["1m", "5m", "1h", "1d"]

    date_info = f"{start_date} to {end_date}" if start_date else f"{days_back} days"
    logger.info(f"Starting backfill for {pair} on {exchange}, {date_info}, timeframes: {timeframes}")
    results = _run_async(backfill_pair(exchange, pair, timeframes, days_back, start_date, end_date))
    logger.info(f"Backfill complete for {pair}: {results}")
    return results
