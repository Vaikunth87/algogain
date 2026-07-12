"""RSI trading strategy (TradingView-style).

Mirrors TV's built-in RSI Strategy: RSI crossing over the oversold level
enters long, crossing under the overbought level enters short. Market
orders; entries reverse the open position (always-in-market when
allow_short).

Live approximation: each on_tick update is treated as one bar (same
tick-as-bar model the Supertrend and Bollinger strategies use).
"""

import logging
from collections import deque

from app.services.strategies.base import BaseStrategy

logger = logging.getLogger(__name__)


def _rsi(closes: list[float], length: int) -> float | None:
    """Wilder-smoothed RSI over the buffer, matching Pine's ta.rsi."""
    if len(closes) < length + 1:
        return None
    gains = losses = 0.0
    for i in range(1, length + 1):
        ch = closes[i] - closes[i - 1]
        gains += max(ch, 0.0)
        losses += max(-ch, 0.0)
    avg_gain = gains / length
    avg_loss = losses / length
    for i in range(length + 1, len(closes)):
        ch = closes[i] - closes[i - 1]
        avg_gain = (avg_gain * (length - 1) + max(ch, 0.0)) / length
        avg_loss = (avg_loss * (length - 1) + max(-ch, 0.0)) / length
    if avg_loss == 0:
        return 100.0
    return 100 - 100 / (1 + avg_gain / avg_loss)


class RSIStrategy(BaseStrategy):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.period = int(self.config.get("period", 14))
        self.oversold = float(self.config.get("oversold", 30))
        self.overbought = float(self.config.get("overbought", 70))
        self.allow_short = bool(self.config.get("allow_short", True))

        self._closes: deque = deque(maxlen=self.period * 5)
        self._prev_rsi: float | None = None
        self._position_size: float = 0.0  # signed: + long, - short

    async def on_tick(self):
        price = await self.get_last_price()
        if not price:
            return

        self._closes.append(price)
        rsi = _rsi(list(self._closes), self.period)
        if rsi is None:
            logger.debug(
                f"Strategy {self.strategy_id}: warming up "
                f"({len(self._closes)}/{self.period + 1} bars)"
            )
            return

        prev = self._prev_rsi
        self._prev_rsi = rsi
        if prev is None:
            return

        qty = await self._entry_size(price)

        if prev <= self.oversold and rsi > self.oversold and self._position_size <= 0:
            if self._position_size < 0:
                result = await self.buy(-self._position_size)
                if result:
                    self._position_size = 0.0
                logger.info(f"Strategy {self.strategy_id}: CLOSE SHORT @ {price:.2f}")
            result = await self.buy(qty)
            if result:
                self._position_size += qty
            logger.info(
                f"Strategy {self.strategy_id}: BUY {qty:.6f} @ {price:.2f} (RSI {rsi:.1f})"
            )

        elif prev >= self.overbought and rsi < self.overbought and self._position_size >= 0:
            if self._position_size > 0:
                result = await self.sell(self._position_size)
                if result:
                    self._position_size = 0.0
                logger.info(f"Strategy {self.strategy_id}: CLOSE LONG @ {price:.2f}")
            if self.allow_short and self._position_size == 0:
                result = await self.sell(qty)
                if result:
                    self._position_size -= qty
                logger.info(
                    f"Strategy {self.strategy_id}: SHORT {qty:.6f} @ {price:.2f} (RSI {rsi:.1f})"
                )

    async def on_stop(self):
        await self.cancel_all()
