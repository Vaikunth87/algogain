"""Live signal notifier — runs the proven strategy math on live Delta candles
and posts entry/exit alerts to Telegram, for cross-verification against
TradingView's own alerts.

Runs on a schedule; on each closed bar it recomputes signals and alerts on any
event newer than the last one it already sent (deduped in Redis). On first run
it baselines silently (no backfill spam) and alerts from the next signal on.
"""
import asyncio
import logging
from datetime import datetime, timezone, timedelta

import redis

from app.config import get_settings
from app.tasks import celery_app
from app.services.data_ingestion import fetch_candles_from_delta, TIMEFRAME_SECONDS
from app.services.live_signals import EVALUATORS
from app.services.telegram import send_telegram, is_configured

settings = get_settings()
logger = logging.getLogger(__name__)
IST = timezone(timedelta(hours=5, minutes=30))

# Strategies monitored for live alerts. Extend as more go live.
MONITORS = [
    {"key": "trend_v2_30m", "evaluator": "trend_v2", "pair": "BTCUSD", "tf": "30m",
     "label": "BTC 30m Trend-v2", "symbol": "BTCUSD.P",
     "strategy_name": "BTC 30m Trend-v2 - TV"},
    {"key": "trend_v2_1m", "evaluator": "trend_v2", "pair": "BTCUSD", "tf": "1m",
     "label": "BTC 1m Trend-v2", "symbol": "BTCUSD.P",
     "strategy_name": "BTC 1m Trend-v2 - TV"},
]
_WINDOW_BARS = 800  # enough warmup + open-position context for either timeframe


def _run_async(coro):
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


async def _record_paper_trade(monitor: dict, event: dict) -> None:
    """Record the signal as a paper fill so it appears on the Paper Trading
    page as a real position/PnL — 'do the same trade', not just alert."""
    from decimal import Decimal
    from sqlalchemy import select
    from app.core.database import async_session
    from app.models.strategy import Strategy
    from app.models.trade import Trade

    async with async_session() as db:
        # attribute to the monitor's named strategy so 30m and 1m paper accounts
        # stay separate; skip (alert-only) if that strategy doesn't exist yet.
        name = monitor.get("strategy_name")
        if name:
            res = await db.execute(select(Strategy).where(Strategy.name == name).limit(1))
        else:
            res = await db.execute(
                select(Strategy).where(Strategy.strategy_type == monitor["evaluator"]).limit(1)
            )
        strat = res.scalar_one_or_none()
        if strat is None:
            return  # no matching strategy row to attribute the paper trade to
        qty = float((strat.config or {}).get("order_amount", 0.005)) or 0.005
        db.add(Trade(
            strategy_id=strat.id,
            exchange="delta_exchange",
            trading_pair=monitor["pair"],
            side=event["side"],
            price=Decimal(str(round(event["price"], 8))),
            quantity=Decimal(str(qty)),
            order_id=f"LIVE-{monitor['key']}-{event['ts']}-{event['kind']}",
            is_paper=True,
            executed_at=datetime.fromtimestamp(event["ts"], tz=timezone.utc),
        ))
        await db.commit()


def _format(monitor: dict, event: dict) -> str:
    t = datetime.fromtimestamp(event["ts"], tz=timezone.utc).astimezone(IST).strftime(
        "%Y-%m-%d %H:%M IST")
    if event["kind"] == "entry":
        head = "🟢 <b>APP: BUY (entry)</b>"
    else:
        head = "🔴 <b>APP: SELL (exit)</b>"
    return (f"{head}\n{monitor['label']} · {monitor['symbol']}\n"
            f"Price: ${event['price']:,.2f}\n{t}")


def _events_for(monitor: dict) -> list[dict]:
    """Fetch live candles and return the strategy's events, in real time.

    Closed bars are evaluated with the proven strategy math. The FORMING bar is
    then checked against the end-of-history state so fills happen when
    TradingView fills them, not a bar later:
      - a pending entry fills at the forming bar's open;
      - an open position exits the moment the forming bar's high/low touches
        the stop or target (fill at the level, like TV's stop/limit orders).
    Duplicate suppression is by event timestamp: when the forming bar later
    closes, the evaluator re-derives the same event with the same ts, which the
    caller's ts > last_ts filter drops.
    """
    tf_sec = TIMEFRAME_SECONDS.get(monitor["tf"], 1800)
    now = int(datetime.now(timezone.utc).timestamp())
    start = now - tf_sec * _WINDOW_BARS
    candles = _run_async(fetch_candles_from_delta(monitor["pair"], monitor["tf"], start, now))
    candles = sorted(candles, key=lambda c: c["time"])
    closed = [c for c in candles if c["time"] + tf_sec <= now]
    forming = candles[-1] if candles and candles[-1]["time"] + tf_sec > now else None

    events, state = EVALUATORS[monitor["evaluator"]](closed, return_state=True)

    if forming is not None:
        if state["pending"]:
            # entry fills at the forming bar's open — alert now, not at bar close
            events.append({"ts": forming["time"], "kind": "entry",
                           "side": "buy", "price": forming["open"]})
        elif state["in_trade"] and state["sl"] is not None:
            exit_px = None
            if forming["low"] <= state["sl"]:
                exit_px = state["sl"]      # stop wins when both touched
            elif forming["high"] >= state["tp"]:
                exit_px = state["tp"]
            if exit_px is not None:
                events.append({"ts": forming["time"], "kind": "exit",
                               "side": "sell", "price": exit_px})
    return events


@celery_app.task(name="signals.check_live")
def check_live_signals():
    """Recompute each monitored strategy on live candles; alert on new events."""
    if not is_configured():
        return "telegram not configured"
    r = redis.from_url(settings.REDIS_URL)
    now = int(datetime.now(timezone.utc).timestamp())
    results = {}
    for m in MONITORS:
        try:
            events = _events_for(m)
            key = f"livesig:{m['key']}:{m['pair']}:{m['tf']}:last_ts"
            last_raw = r.get(key)
            if last_raw is None:
                # first run: baseline to newest event so we don't replay history
                baseline = max((e["ts"] for e in events), default=now)
                r.set(key, baseline)
                results[m["key"]] = "baselined"
                continue
            last_ts = int(last_raw)
            new = [e for e in events if e["ts"] > last_ts]
            for e in new:
                # do the same trade (paper) + alert, at the bar close
                try:
                    _run_async(_record_paper_trade(m, e))
                except Exception as tex:
                    logger.error(f"paper trade record failed for {m['key']}: {tex}")
                _run_async(send_telegram(_format(m, e)))
            if events:
                r.set(key, max(max(e["ts"] for e in events), last_ts))
            results[m["key"]] = f"{len(new)} new"
        except Exception as ex:
            logger.error(f"live signal check failed for {m['key']}: {ex}")
            results[m["key"]] = f"error: {ex}"
    logger.info(f"live signal check: {results}")
    return results


@celery_app.task(name="signals.test_alert")
def test_alert():
    """Send the most recent computed event as a one-off TEST alert, so the chain
    can be verified now without waiting for a live signal."""
    if not is_configured():
        return "telegram not configured"
    out = {}
    for m in MONITORS:
        events = _events_for(m)
        if not events:
            out[m["key"]] = "no events"
            continue
        e = events[-1]
        msg = "🧪 <b>TEST</b> — most recent computed signal\n" + _format(m, e)
        ok = _run_async(send_telegram(msg))
        out[m["key"]] = {"sent": ok, "event": {**e, "ist": datetime.fromtimestamp(
            e["ts"], tz=timezone.utc).astimezone(IST).strftime("%Y-%m-%d %H:%M")}}
    return out
