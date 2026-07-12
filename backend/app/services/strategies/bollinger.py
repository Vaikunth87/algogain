"""Bollinger Bands trading strategy (TradingView-style).

Mirrors TV's built-in Bollinger Bands Strategy: when close crosses back
inside a band, a stop order is armed at that band's price for exactly one
bar; it fires if price re-touches the level, otherwise it is canceled.
Entries reverse the open position (always-in-market when allow_short).

Live approximation: each on_tick update is treated as one bar (same
tick-as-bar model the Supertrend strategy uses).
"""

import logging
import math
from collections import deque

from app.services.strategies.base import BaseStrategy

logger = logging.getLogger(__name__)


class BollingerStrategy(BaseStrategy):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.period = int(self.config.get("period", 20))
        self.multiplier = float(self.config.get("multiplier", 2.0))
        self.allow_short = bool(self.config.get("allow_short", True))

        self._closes: deque = deque(maxlen=self.period + 2)
        self._prev_close: float | None = None
        self._prev_lower: float | None = None
        self._prev_upper: float | None = None
        # pending stop armed by the previous tick's cross: (side, stop_price)
        self._pending: tuple[str, float] | None = None
        self._position_size: float = 0.0  # signed: + long, - short

    def _bands(self) -> tuple[float, float] | None:
        if len(self._closes) < self.period:
            return None
        window = list(self._closes)[-self.period:]
        mean = sum(window) / self.period
        var = sum((c - mean) ** 2 for c in window) / self.period  # population, like ta.stdev
        dev = self.multiplier * math.sqrt(var)
        return mean - dev, mean + dev

    async def _enter(self, side: str, price: float):
        qty = await self._entry_size(price)
        if side == "long":
            if self._position_size < 0:
                result = await self.buy(-self._position_size)
                if result:
                    self._position_size = 0.0
                logger.info(f"Strategy {self.strategy_id}: CLOSE SHORT @ {price:.2f}")
            result = await self.buy(qty)
            if result:
                self._position_size += qty
            logger.info(f"Strategy {self.strategy_id}: BUY {qty:.6f} @ {price:.2f}")
        else:
            if self._position_size > 0:
                result = await self.sell(self._position_size)
                if result:
                    self._position_size = 0.0
                logger.info(f"Strategy {self.strategy_id}: CLOSE LONG @ {price:.2f}")
            if self.allow_short and self._position_size == 0:
                result = await self.sell(qty)
                if result:
                    self._position_size -= qty
                logger.info(f"Strategy {self.strategy_id}: SHORT {qty:.6f} @ {price:.2f}")

    async def on_tick(self):
        price = await self.get_last_price()
        if not price:
            return

        self._closes.append(price)
        bands = self._bands()
        if bands is None:
            logger.debug(
                f"Strategy {self.strategy_id}: warming up "
                f"({len(self._closes)}/{self.period} bars)"
            )
            return
        lower, upper = bands

        # 1) pending stop from the previous bar: fires if price touches the
        #    level this bar, otherwise it expires (one-bar lifetime).
        if self._pending is not None:
            side, stop = self._pending
            self._pending = None
            if side == "long" and price >= stop and self._position_size <= 0:
                await self._enter("long", price)
            elif side == "short" and price <= stop and self._position_size >= 0:
                await self._enter("short", price)

        # 2) detect crosses at this bar close -> arm a stop for the next bar
        if self._prev_lower is not None:
            if self._prev_close <= self._prev_lower and price > lower:
                self._pending = ("long", lower)
            elif self._prev_close >= self._prev_upper and price < upper:
                self._pending = ("short", upper)

        self._prev_close, self._prev_lower, self._prev_upper = price, lower, upper

    async def on_stop(self):
        await self.cancel_all()
