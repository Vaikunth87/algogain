"""Live signal notifier — runs the proven strategy math on live Delta candles
and posts entry/exit alerts to Telegram, for cross-verification against
TradingView's own alerts.

Runs on a schedule; on each closed bar it recomputes signals and alerts on any
event newer than the last one it already sent (deduped in Redis). On first run
it baselines silently (no backfill spam) and alerts from the next signal on.
"""
import asyncio
import html
import json
import logging
import re
from contextlib import asynccontextmanager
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
    {"key": "trend_v2_eth_1m", "evaluator": "trend_v2", "pair": "ETHUSD", "tf": "1m",
     "label": "ETH 1m Trend-v2", "symbol": "ETHUSD.P",
     "strategy_name": "ETH 1m Trend-v2 - TV"},
]
_WINDOW_BARS = 800  # enough warmup + open-position context for either timeframe
_CATASTROPHE_MULT = 1.5  # exchange bracket sits this far beyond strategy SL/TP


def _run_async(coro):
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


@asynccontextmanager
async def _task_session():
    """DB session on an engine created in the CURRENT event loop.

    _run_async gives every coroutine its own short-lived loop, but the
    app-global engine pools connections bound to whichever loop created them —
    a later loop that checks one out gets 'Future attached to a different
    loop' and leaves the connection mid-operation for everyone after it.
    A per-call NullPool engine keeps connections loop-local; events are rare,
    so the extra connect cost is irrelevant.
    """
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
    from sqlalchemy.pool import NullPool

    engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    try:
        maker = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        async with maker() as session:
            yield session
    finally:
        await engine.dispose()


async def _record_paper_trade(monitor: dict, event: dict) -> None:
    """Record the signal as a paper fill so it appears on the Paper Trading
    page as a real position/PnL — 'do the same trade', not just alert."""
    from decimal import Decimal
    from sqlalchemy import select
    from app.models.strategy import Strategy
    from app.models.trade import Trade

    async with _task_session() as db:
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


async def _execute_live_trade(monitor: dict, event: dict) -> str | None:
    """Mirror the signal as a REAL Delta Exchange order — but only when the
    monitor's strategy row is explicitly flagged live (is_paper=False) and has
    a linked delta_exchange account. Returns a status line for the Telegram
    alert, or None when live trading is not enabled for this strategy.

    Safety: exits are reduce-only and sized to the actual open position, so a
    stray sell can never open a short; entries are skipped if a long is
    already open (e.g. after a restart replaying an event).
    """
    from decimal import Decimal
    from sqlalchemy import select
    from app.core.encryption import decrypt_api_key
    from app.models.exchange_account import ExchangeAccount
    from app.models.strategy import Strategy
    from app.models.trade import Trade
    from app.services.exchange.delta_trading import DeltaTradingClient

    name = monitor.get("strategy_name")
    if not name:
        return None
    async with _task_session() as db:
        res = await db.execute(select(Strategy).where(Strategy.name == name).limit(1))
        strat = res.scalar_one_or_none()
        if strat is None or strat.is_paper or strat.account_id is None:
            return None
        acct = await db.get(ExchangeAccount, strat.account_id)
        if acct is None or acct.exchange != "delta_exchange":
            return None

        api_key = decrypt_api_key(acct.api_key_enc, strat.user_id)
        api_secret = decrypt_api_key(acct.api_secret_enc, strat.user_id)
        client = DeltaTradingClient(api_key, api_secret, testnet=acct.is_testnet)

        product = await client.get_product(monitor["pair"])
        if not product:
            raise RuntimeError(f"Delta product not found for {monitor['pair']}")
        pid = product["id"]
        contract_value = float(product.get("contract_value") or 0.001)  # BTC per contract
        contracts = int((strat.config or {}).get("live_contracts", 1)) or 1

        pos = await client.get_positions(pid)
        if isinstance(pos, list):
            pos = pos[0] if pos else {}
        open_size = int(pos.get("size") or 0)

        bracket_note = ""
        if event["side"] == "buy":
            if open_size > 0:
                return f"⚠️ LIVE: skipped BUY — already long {open_size} contract(s)"
            # park a CATASTROPHE bracket on the exchange: 1.5× the strategy's
            # SL/TP distances. The 10s monitor owns normal exits at the true
            # trailing levels; the exchange bracket only catches violent moves
            # our poll can't beat. At 1.0× a static bracket sits tighter than
            # the trailed level whenever ATR grows and clips winners (seen:
            # a +$111 trade stopped out at the dip for -$61).
            tick = float(product.get("tick_size") or 0.5)
            sl_px = tp_px = None
            if event.get("sl") and event.get("tp"):
                ref = event["price"]
                sl_raw = ref - (ref - event["sl"]) * _CATASTROPHE_MULT
                tp_raw = ref + (event["tp"] - ref) * _CATASTROPHE_MULT
                sl_px = round(round(sl_raw / tick) * tick, 2)
                tp_px = round(round(tp_raw / tick) * tick, 2)
                bracket_note = (f"\n🛡 Catastrophe bracket: SL ${sl_px:,.2f} / "
                                f"TP ${tp_px:,.2f} (monitor exits at strategy levels)")
            try:
                order = await client.place_order(
                    pid, "buy", contracts,
                    bracket_stop_loss=sl_px, bracket_take_profit=tp_px)
            except Exception as bex:
                if sl_px is None:
                    raise
                # never miss an entry over bracket params — the monitor's own
                # exit detection still protects the position
                logger.warning(f"bracket entry rejected ({bex}); retrying plain")
                bracket_note = "\n⚠️ exchange rejected bracket — entered without it (monitor exit active)"
                order = await client.place_order(pid, "buy", contracts)
            filled = contracts
        else:
            if open_size <= 0:
                # the exchange bracket may have closed the position before our
                # poll noticed the exit — book that fill so live P&L is honest
                res = await db.execute(
                    select(Trade).where(Trade.strategy_id == strat.id,
                                        Trade.is_paper == False)  # noqa: E712
                    .order_by(Trade.executed_at.desc()).limit(1))
                last = res.scalar_one_or_none()
                if last is None or last.side != "buy":
                    return "⚠️ LIVE: skipped SELL — no open position"
                fills = await client.get_fills(pid, page_size=5)
                sells = [f for f in fills if f.get("side") == "sell"]
                if not sells:
                    return "⚠️ LIVE: skipped SELL — no open position, no closing fill found"
                f = sells[0]
                fpx = Decimal(str(f.get("price")))
                fsize = int(f.get("size") or 0)
                db.add(Trade(
                    strategy_id=strat.id,
                    exchange="delta_exchange",
                    trading_pair=monitor["pair"],
                    side="sell",
                    price=fpx,
                    quantity=Decimal(str(fsize * contract_value)),
                    order_id=f"DELTA-FILL-{f.get('id')}",
                    trade_type="taker",
                    is_paper=False,
                    executed_at=datetime.now(timezone.utc),
                ))
                await db.commit()
                return (f"💰 LIVE: closed earlier by exchange bracket — "
                        f"SELL {fsize} contract(s) @ ${float(fpx):,.2f}")
            order = await client.place_order(pid, "sell", open_size, reduce_only=True)
            filled = open_size

        fill_px = order.get("average_fill_price") or order.get("avg_fill_price")
        px = Decimal(str(fill_px)) if fill_px else Decimal(str(round(event["price"], 8)))
        db.add(Trade(
            strategy_id=strat.id,
            exchange="delta_exchange",
            trading_pair=monitor["pair"],
            side=event["side"],
            price=px,
            quantity=Decimal(str(filled * contract_value)),
            order_id=f"DELTA-{order.get('id')}",
            trade_type="taker",
            is_paper=False,
            executed_at=datetime.now(timezone.utc),
        ))
        await db.commit()
        env = "TESTNET" if acct.is_testnet else "LIVE"
        px_txt = f"${float(px):,.2f}" if fill_px else "fill pending"
        return f"💰 {env}: {event['side'].upper()} {filled} contract(s) filled @ {px_txt}{bracket_note}"


def _format(monitor: dict, event: dict) -> str:
    t = datetime.fromtimestamp(event["ts"], tz=timezone.utc).astimezone(IST).strftime(
        "%Y-%m-%d %H:%M IST")
    if event["kind"] == "entry":
        head = "🟢 <b>APP: BUY (entry)</b>"
    else:
        head = "🔴 <b>APP: SELL (exit)</b>"
    return (f"{head}\n{monitor['label']} · {monitor['symbol']}\n"
            f"Price: ${event['price']:,.2f}\n{t}")


def _events_for(monitor: dict, candles: list[dict], now: int) -> list[dict]:
    """Return the strategy's events over prefetched live candles, in real time.

    Closed bars are evaluated with the proven strategy math. The FORMING bar is
    then checked against the end-of-history state so fills happen when
    TradingView fills them, not a bar later:
      - a pending entry fills at the forming bar's open;
      - an open position exits the moment the forming bar's high/low touches
        the stop or target. The exit is PRICED at the bar's latest traded
        price (forming close), not the bracket level, to match what
        TradingView's alert prints ({{close}} at the moment the order fires).
    Duplicate suppression is by event timestamp: when the forming bar later
    closes, the evaluator re-derives the same event with the same ts, which the
    caller's ts > last_ts filter drops.
    """
    tf_sec = TIMEFRAME_SECONDS.get(monitor["tf"], 1800)
    candles = sorted(candles, key=lambda c: c["time"])
    closed = [c for c in candles if c["time"] + tf_sec <= now]
    forming = candles[-1] if candles and candles[-1]["time"] + tf_sec > now else None

    events, state = EVALUATORS[monitor["evaluator"]](closed, return_state=True)

    if forming is not None:
        if state["pending"]:
            # entry fills at the forming bar's open — alert now, not at bar close.
            # Carry the initial bracket so the live path can park SL/TP orders
            # on the exchange (same math as the evaluator: entry ± ATR*mult).
            e = {"ts": forming["time"], "kind": "entry",
                 "side": "buy", "price": forming["open"]}
            if state.get("atr"):
                e["sl"] = forming["open"] - state["atr"] * state["risk"]
                e["tp"] = forming["open"] + state["atr"] * state["reward"]
            events.append(e)
        elif state["in_trade"] and state["sl"] is not None:
            if forming["low"] <= state["sl"] or forming["high"] >= state["tp"]:
                # TV convention: the alert prints the traded price when the
                # exit order fires, not the SL/TP level itself
                events.append({"ts": forming["time"], "kind": "exit",
                               "side": "sell", "price": forming["close"]})
    return events


async def _fetch_all_candles(now: int) -> dict:
    """Fetch every monitor's candle window concurrently (one RTT, not N).
    A monitor whose fetch failed maps to its exception."""
    async def one(m):
        tf_sec = TIMEFRAME_SECONDS.get(m["tf"], 1800)
        return await fetch_candles_from_delta(
            m["pair"], m["tf"], now - tf_sec * _WINDOW_BARS, now)
    got = await asyncio.gather(*(one(m) for m in MONITORS), return_exceptions=True)
    return {m["key"]: g for m, g in zip(MONITORS, got)}


_heartbeat = {"n": 0}  # per-worker-process counter for quiet-mode logging


@celery_app.task(name="signals.check_live")
def check_live_signals():
    """Recompute each monitored strategy on live candles; alert on new events.

    Runs every second: a Redis single-flight lock makes overlapping ticks
    no-ops (two concurrent runs could otherwise both pass the position check
    and double-buy), and quiet runs only log a once-a-minute heartbeat.
    """
    if not is_configured():
        return "telegram not configured"
    r = redis.from_url(settings.REDIS_URL)
    if not r.set("livesig:running", "1", nx=True, ex=15):
        return "skipped: previous check still running"
    try:
        return _check_live_locked(r)
    finally:
        r.delete("livesig:running")


def _check_live_locked(r) -> dict:
    now = int(datetime.now(timezone.utc).timestamp())
    candles_by_key = _run_async(_fetch_all_candles(now))
    results = {}
    for m in MONITORS:
        try:
            candles = candles_by_key.get(m["key"])
            if isinstance(candles, BaseException):
                raise candles
            events = _events_for(m, candles, now)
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
                # staleness guard: the sliding candle window makes Wilder-RMA
                # indicators drift, so borderline HISTORICAL signals can appear
                # retroactively (seen: an entry surfacing 11h late and trading).
                # Anything older than a few bars is a replay, not a signal.
                age = now - e["ts"]
                if age > 3 * TIMEFRAME_SECONDS.get(m["tf"], 1800):
                    logger.warning(
                        f"stale event suppressed for {m['key']}: {e['kind']} "
                        f"ts={e['ts']} age={age}s")
                    t = datetime.fromtimestamp(e["ts"], tz=timezone.utc).astimezone(
                        IST).strftime("%Y-%m-%d %H:%M IST")
                    _run_async(send_telegram(
                        f"ℹ️ Stale signal suppressed — {m['label']} "
                        f"{e['side'].upper()} from {t} ({age // 60} min old); "
                        f"no order placed."))
                    continue
                # do the same trade (paper + live if enabled) + alert
                try:
                    _run_async(_record_paper_trade(m, e))
                except Exception as tex:
                    logger.error(f"paper trade record failed for {m['key']}: {tex}")
                try:
                    live_line = _run_async(_execute_live_trade(m, e))
                except Exception as lex:
                    logger.error(f"LIVE order failed for {m['key']}: {lex}")
                    live_line = f"🚨 LIVE ORDER FAILED: {html.escape(str(lex)[:300])}"
                msg = _format(m, e)
                if live_line:
                    msg += f"\n{live_line}"
                _run_async(send_telegram(msg))
            if events:
                r.set(key, max(max(e["ts"] for e in events), last_ts))
            results[m["key"]] = f"{len(new)} new"
        except Exception as ex:
            logger.error(f"live signal check failed for {m['key']}: {ex}")
            results[m["key"]] = f"error: {ex}"
    _heartbeat["n"] += 1
    if any(v not in ("0 new", "baselined") for v in results.values()) \
            or _heartbeat["n"] % 60 == 0:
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

# --- TradingView webhook-first execution ------------------------------------
# The webhook path trades TV's alert the moment it arrives (~1-2s end to end)
# instead of waiting for the next poll. The polling monitor stays on as
# verifier, paper-book keeper, and backup executor; the already-long /
# no-position guards in _execute_live_trade make the two paths collide safely.

def _parse_tv_alert(raw: str) -> dict | None:
    """Extract side/price from a TV alert payload — JSON ({"action": "buy",
    "price": ..., "strategy": "trend_v2_1m"}) or the Symbol:/Price:/Action:
    text template the alerts currently use."""
    try:
        data = json.loads(raw)
        if isinstance(data, dict):
            act = str(data.get("action", "")).lower()
            if act in ("buy", "sell"):
                px = data.get("price")
                return {"side": act,
                        "price": float(px) if px is not None else None,
                        "strategy": data.get("strategy")}
    except Exception:
        pass
    act = re.search(r"Action:\s*(buy|sell)", raw, re.IGNORECASE)
    if not act:
        return None
    px = re.search(r"Price:\s*([\d.]+)", raw)
    return {"side": act.group(1).lower(),
            "price": float(px.group(1)) if px else None,
            "strategy": None}


def _monitor_for_alert(parsed: dict, raw: str) -> dict | None:
    """Map an alert to a MONITORS entry — by explicit strategy key, else by
    the timeframe mentioned in the alert text ('30' before '1 min')."""
    if parsed.get("strategy"):
        for m in MONITORS:
            if m["key"] == parsed["strategy"]:
                return m
    # parse "1 Min" / "30 min" from the alert title ONLY as "<n> min" — a bare
    # substring check like '"30" in raw' also matches the PRICE (63*30*5.5)
    # and misroutes; seen live with BTC in the $63k band
    mnum = re.search(r"(\d+)\s*-?\s*min\b", raw.lower())
    if not mnum:
        return None
    tf = f"{mnum.group(1)}m"
    # multiple pairs share a timeframe, so the symbol must disambiguate;
    # alerts without a recognizable symbol default to BTC (the original alert)
    sym = re.search(r"Symbol:\s*([A-Z0-9]+)\.?", raw)
    pair = None
    if sym:
        pair = next((m["pair"] for m in MONITORS
                     if sym.group(1).startswith(m["pair"])), None)
    return next((m for m in MONITORS
                 if m["tf"] == tf and m["pair"] == (pair or "BTCUSD")), None)


async def _live_bracket_levels(monitor: dict, ref_price: float):
    """Strategy-level SL/TP around ref_price from the current ATR (the
    catastrophe widening happens inside _execute_live_trade). (None, None)
    during warmup — the entry then goes in unbracketed, monitor protects."""
    tf_sec = TIMEFRAME_SECONDS.get(monitor["tf"], 1800)
    now = int(datetime.now(timezone.utc).timestamp())
    candles = await fetch_candles_from_delta(
        monitor["pair"], monitor["tf"], now - tf_sec * 150, now)
    closed = sorted((c for c in candles if c["time"] + tf_sec <= now),
                    key=lambda c: c["time"])
    _, state = EVALUATORS[monitor["evaluator"]](closed, return_state=True)
    if not state.get("atr"):
        return None, None
    return (ref_price - state["atr"] * state["risk"],
            ref_price + state["atr"] * state["reward"])


async def execute_tv_webhook(raw: str) -> str | None:
    """Execute a TradingView alert immediately. Returns a Telegram status
    line, or None when the alert isn't a tradeable buy/sell signal."""
    parsed = _parse_tv_alert(raw)
    if not parsed:
        return None
    monitor = _monitor_for_alert(parsed, raw)
    if monitor is None:
        return None
    event = {"ts": int(datetime.now(timezone.utc).timestamp()),
             "kind": "entry" if parsed["side"] == "buy" else "exit",
             "side": parsed["side"], "price": parsed["price"] or 0.0}
    if parsed["side"] == "buy" and parsed["price"]:
        sl, tp = await _live_bracket_levels(monitor, parsed["price"])
        if sl and tp:
            event["sl"], event["tp"] = sl, tp
    line = await _execute_live_trade(monitor, event)
    return f"⚡ webhook-exec: {line}" if line else None

# --- Daily summary -----------------------------------------------------------

async def _summary_for(db, strat, is_paper: bool, start, now) -> str | None:
    """One summary line for a (strategy, paper-flag) book over [start, now).
    Round trips are consecutive buy→sell fills; a sell whose buy landed
    before the window still counts its round trip today (it closed today)."""
    from sqlalchemy import select
    from app.models.trade import Trade

    res = await db.execute(
        select(Trade).where(Trade.strategy_id == strat.id,
                            Trade.is_paper == is_paper,
                            Trade.executed_at >= start)
        .order_by(Trade.executed_at))
    trades = list(res.scalars().all())
    if not trades:
        return None
    res = await db.execute(
        select(Trade).where(Trade.strategy_id == strat.id,
                            Trade.is_paper == is_paper,
                            Trade.executed_at < start)
        .order_by(Trade.executed_at.desc()).limit(1))
    prev = res.scalar_one_or_none()

    entry = (float(prev.price), float(prev.quantity)) \
        if prev is not None and prev.side == "buy" else None
    pnl = 0.0
    trips = wins = 0
    for t in trades:
        if t.side == "buy":
            entry = (float(t.price), float(t.quantity))
        elif entry is not None:
            gain = (float(t.price) - entry[0]) * entry[1]
            pnl += gain
            trips += 1
            wins += gain > 0
            entry = None
    tag = "💰 LIVE" if not is_paper else "📝 paper"
    line = (f"{tag} · {strat.name.replace(' - TV', '')}: "
            f"{len(trades)} fills · {trips} round trips")
    if trips:
        line += f" · {wins}W/{trips - wins}L · PnL ${pnl:+,.2f}"
    if entry is not None:
        line += f" · open long from ${entry[0]:,.2f}"
    return line


async def _daily_summary() -> str:
    from sqlalchemy import select
    from app.models.strategy import Strategy

    now = datetime.now(timezone.utc)
    start = now - timedelta(hours=24)
    lines = []
    async with _task_session() as db:
        res = await db.execute(select(Strategy).order_by(Strategy.name))
        for strat in res.scalars().all():
            for is_paper in (False, True):
                line = await _summary_for(db, strat, is_paper, start, now)
                if line:
                    lines.append(line)
    stamp = now.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
    if not lines:
        body = "No trades in the last 24 hours."
    else:
        body = "\n".join(lines)
    msg = f"📊 <b>Daily Summary</b> — {stamp}\n(last 24 h)\n\n{body}"
    await send_telegram(msg)
    return f"{len(lines)} book(s) reported"


@celery_app.task(name="signals.daily_summary")
def daily_summary():
    """Post the last-24h trade count + PnL per strategy book to Telegram."""
    if not is_configured():
        return "telegram not configured"
    return _run_async(_daily_summary())
