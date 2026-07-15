"""BTC 30m Trend-v2 custom strategy (live).

Long-only. Enter when flat AND RSI(rsi_period) > rsi_ob AND close > upper
Bollinger(bb_len, bb_mult). On fill, set stop = entry - ATR(atr_len)*risk and
target = entry + ATR*reward, both recomputed every bar off the fixed entry
price and the current ATR (the bracket trails with volatility, matching the
Pine). Exit when price touches the stop or target.

Live approximation: each on_tick update is treated as one bar (same
tick-as-bar model the other indicator strategies use).
"""

import logging
import math
from collections import deque

from app.services.strategies.base import BaseStrategy

logger = logging.getLogger(__name__)


def _rma(values: list[float], length: int) -> float | None:
    """Wilder RMA of the last `length`+ values (final value only)."""
    if len(values) < length:
        return None
    seed = sum(values[:length]) / length
    val = seed
    for v in values[length:]:
        val = (val * (length - 1) + v) / length
    return val


class TrendV2Strategy(BaseStrategy):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.rsi_period = int(self.config.get("rsi_period", 21))
        self.rsi_ob = float(self.config.get("rsi_ob", 70))
        self.bb_len = int(self.config.get("bb_len", 10))
        self.bb_mult = float(self.config.get("bb_mult", 2.0))
        self.atr_len = int(self.config.get("atr_len", 10))
        self.risk_mult = float(self.config.get("risk_mult", 3.0))
        self.reward_mult = float(self.config.get("reward_mult", 4.0))

        buf = max(self.rsi_period, self.bb_len, self.atr_len) * 4 + 5
        self._closes: deque = deque(maxlen=buf)
        self._highs: deque = deque(maxlen=buf)
        self._lows: deque = deque(maxlen=buf)
        self._entry_px: float | None = None
        self._sl: float | None = None
        self._tp: float | None = None
        self._position_size: float = 0.0

    def _rsi(self) -> float | None:
        c = list(self._closes)
        if len(c) < self.rsi_period + 1:
            return None
        gains = [max(c[i] - c[i - 1], 0.0) for i in range(1, len(c))]
        losses = [max(c[i - 1] - c[i], 0.0) for i in range(1, len(c))]
        ag = _rma(gains, self.rsi_period)
        al = _rma(losses, self.rsi_period)
        if ag is None:
            return None
        return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)

    def _upper_bb(self) -> float | None:
        c = list(self._closes)
        if len(c) < self.bb_len:
            return None
        w = c[-self.bb_len:]
        m = sum(w) / self.bb_len
        var = sum((x - m) ** 2 for x in w) / self.bb_len
        return m + self.bb_mult * math.sqrt(var)

    def _atr(self) -> float | None:
        h, l, c = list(self._highs), list(self._lows), list(self._closes)
        if len(c) < self.atr_len + 1:
            return None
        tr = [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
              for i in range(1, len(c))]
        return _rma(tr, self.atr_len)

    async def on_tick(self):
        price = await self.get_last_price()
        if not price:
            return
        ob = await self.client.get_orderbook(self.product_id)
        bid = float(ob["buy"][0]["price"]) if ob.get("buy") else price
        ask = float(ob["sell"][0]["price"]) if ob.get("sell") else price
        self._highs.append(ask)
        self._lows.append(bid)
        self._closes.append(price)

        atr = self._atr()

        # manage an open long
        if self._position_size > 0 and self._entry_px is not None:
            if self._sl is not None and (price <= self._sl or price >= self._tp):
                exit_reason = "STOP" if price <= self._sl else "TARGET"
                result = await self.sell(self._position_size)
                if result:
                    self._position_size = 0.0
                    self._entry_px = self._sl = self._tp = None
                logger.info(f"Strategy {self.strategy_id}: EXIT ({exit_reason}) @ {price:.2f}")
                return
            if atr:
                self._sl = self._entry_px - atr * self.risk_mult
                self._tp = self._entry_px + atr * self.reward_mult
            return

        # flat: check entry signal
        rsi = self._rsi()
        upper = self._upper_bb()
        if rsi is None or upper is None:
            logger.debug(f"Strategy {self.strategy_id}: warming up ({len(self._closes)} bars)")
            return
        if self._position_size == 0 and rsi > self.rsi_ob and price > upper:
            qty = await self._entry_size(price)
            result = await self.buy(qty)
            if result:
                self._position_size += qty
                self._entry_px = price
                if atr:
                    self._sl = price - atr * self.risk_mult
                    self._tp = price + atr * self.reward_mult
            logger.info(
                f"Strategy {self.strategy_id}: BUY {qty:.6f} @ {price:.2f} "
                f"(RSI {rsi:.1f} > {self.rsi_ob}, close > upperBB {upper:.1f})"
            )

    async def on_stop(self):
        await self.cancel_all()
