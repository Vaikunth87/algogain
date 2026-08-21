"""Live signal evaluation — runs a strategy's proven logic on live candles.

Pulls the same Delta Exchange data TradingView charts (price-identical), runs
the validated strategy math on each CLOSED bar, and emits entry/exit events so
they can be pushed to Telegram and cross-checked against TradingView's own
alerts. This mirrors the backtest engine (not the tick-as-bar live engine), so
signals fire on real bar closes and match TradingView's timing and prices.
"""
import math


def _wilder_rma(values: list[float], length: int) -> list[float | None]:
    out: list[float | None] = [None] * len(values)
    if len(values) < length:
        return out
    seed = sum(values[:length]) / length
    out[length - 1] = seed
    prev = seed
    for i in range(length, len(values)):
        prev = (prev * (length - 1) + values[i]) / length
        out[i] = prev
    return out


def evaluate_trendv2(candles: list[dict], rsi_p: int = 21, rsi_ob: float = 70,
                     bb_len: int = 10, bb_mult: float = 2.0, atr_len: int = 10,
                     risk: float = 3.0, reward: float = 4.0,
                     return_state: bool = False):
    """Return the strategy's trade events over `candles` (ascending by time).

    Each event: {"ts": <exec bar epoch>, "kind": "entry"|"exit",
                 "side": "buy"|"sell", "price": <fill price>}.
    Long-only: entry when RSI>overbought AND close>upper BB, market fill at the
    next bar open. Stop = entry - ATR*risk, target = entry + ATR*reward, both
    recomputed each bar off the fixed entry and current ATR (trailing). Exit
    intrabar: stop if low<=SL, target if high>=TP (stop wins if both).

    With return_state=True, also returns the end-of-history state
    {"pending", "in_trade", "entry_px", "sl", "tp"} so a caller can act on the
    FORMING bar in real time (fill a pending entry at its open; exit the moment
    its high/low touches the bracket) instead of waiting for the bar to close.
    """
    n = len(candles)
    if n < max(rsi_p, bb_len, atr_len) + 2:
        empty_state = {"pending": False, "in_trade": False,
                       "entry_px": None, "sl": None, "tp": None,
                       "atr": None, "risk": risk, "reward": reward}
        return ([], empty_state) if return_state else []
    o = [c["open"] for c in candles]
    h = [c["high"] for c in candles]
    lo = [c["low"] for c in candles]
    cl = [c["close"] for c in candles]

    # RSI (Wilder)
    gains = [0.0] * n
    losses = [0.0] * n
    for i in range(1, n):
        ch = cl[i] - cl[i - 1]
        gains[i] = max(ch, 0.0)
        losses[i] = max(-ch, 0.0)
    ag = _wilder_rma(gains[1:], rsi_p)
    al = _wilder_rma(losses[1:], rsi_p)
    rsi: list[float | None] = [None] * n
    for i in range(1, n):
        g, a = ag[i - 1], al[i - 1]
        if g is None:
            continue
        rsi[i] = 100.0 if a == 0 else 100 - 100 / (1 + g / a)

    # ATR (Wilder)
    tr = [0.0] * n
    for i in range(1, n):
        tr[i] = max(h[i] - lo[i], abs(h[i] - cl[i - 1]), abs(lo[i] - cl[i - 1]))
    atr_s = _wilder_rma(tr[1:], atr_len)
    atr: list[float | None] = [None] + atr_s

    # Bollinger upper (population stdev)
    upper: list[float | None] = [None] * n
    for i in range(bb_len - 1, n):
        w = cl[i - bb_len + 1:i + 1]
        m = sum(w) / bb_len
        var = sum((x - m) ** 2 for x in w) / bb_len
        upper[i] = m + bb_mult * math.sqrt(var)

    events: list[dict] = []
    in_trade = False
    pending = False
    sl = tp = entry_px = None

    for i in range(n):
        if pending:
            pending = False
            entry_px = o[i]
            in_trade = True
            sl = tp = None
            events.append({"ts": candles[i]["time"], "kind": "entry",
                           "side": "buy", "price": entry_px})
        if in_trade and sl is not None:
            hit_sl = lo[i] <= sl
            hit_tp = h[i] >= tp
            exit_px = sl if hit_sl else (tp if hit_tp else None)
            if exit_px is not None:
                events.append({"ts": candles[i]["time"], "kind": "exit",
                               "side": "sell", "price": exit_px})
                in_trade = False
                sl = tp = entry_px = None
        if in_trade and atr[i] is not None:
            sl = entry_px - atr[i] * risk
            tp = entry_px + atr[i] * reward
        if not in_trade and not pending and rsi[i] is not None and upper[i] is not None:
            if rsi[i] > rsi_ob and cl[i] > upper[i]:
                pending = True

    if return_state:
        # atr[-1] lets a caller derive the bracket for an entry that fills on
        # the NEXT (forming) bar: sl = fill - atr*risk, tp = fill + atr*reward
        state = {"pending": pending, "in_trade": in_trade,
                 "entry_px": entry_px, "sl": sl, "tp": tp,
                 "atr": atr[-1], "risk": risk, "reward": reward}
        return events, state
    return events


EVALUATORS = {"trend_v2": evaluate_trendv2}
