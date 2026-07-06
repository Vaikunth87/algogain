"""Supertrend indicator-based trading strategy."""

import logging
from collections import deque

import numpy as np

from app.services.strategies.base import BaseStrategy

logger = logging.getLogger(__name__)


def _compute_supertrend(highs, lows, closes, period: int, multiplier: float):
    """Compute supertrend direction for all bars in the rolling buffer.

    Returns the current direction: 1 (uptrend) or -1 (downtrend), or None if
    there are not enough bars to compute ATR.
    """
    n = len(closes)
    if n < period + 2:
        return None

    h = np.array(highs, dtype=float)
    l = np.array(lows, dtype=float)
    c = np.array(closes, dtype=float)

    # True Range (vectorised, skipping bar 0 which has no previous close)
    tr = np.maximum(h[1:] - l[1:],
                    np.maximum(np.abs(h[1:] - c[:-1]),
                               np.abs(l[1:] - c[:-1])))

    # Wilder-smoothed ATR from bar `period` onwards
    atr = np.empty(n)
    atr[:] = np.nan
    atr[period] = float(np.mean(tr[:period]))
    for i in range(period + 1, n):
        atr[i] = (atr[i - 1] * (period - 1) + tr[i - 1]) / period

    basic_upper = (h + l) / 2.0 + multiplier * atr
    basic_lower = (h + l) / 2.0 - multiplier * atr

    final_upper = basic_upper.copy()
    final_lower = basic_lower.copy()
    direction = np.ones(n)

    for i in range(period + 1, n):
        # Tighten upper band only downward
        if basic_upper[i] < final_upper[i - 1] or c[i - 1] > final_upper[i - 1]:
            final_upper[i] = basic_upper[i]
        else:
            final_upper[i] = final_upper[i - 1]

        # Tighten lower band only upward
        if basic_lower[i] > final_lower[i - 1] or c[i - 1] < final_lower[i - 1]:
            final_lower[i] = basic_lower[i]
        else:
            final_lower[i] = final_lower[i - 1]

        if direction[i - 1] == 1.0:
            direction[i] = 1.0 if c[i] >= final_lower[i] else -1.0
        else:
            direction[i] = -1.0 if c[i] <= final_upper[i] else 1.0

    return int(direction[-1])


class SupertrendStrategy(BaseStrategy):
    """Supertrend indicator strategy.

    Always-in-market like the backtest engine: opens a long on a bullish flip
    and (when allow_short) reverses into a short on a bearish flip, so live
    behavior mirrors backtested results.

    Position sizing, in priority order (same as BTSupertrendStrategy):
      1. size_pct > 0: percent of exchange USD equity per trade (compounding).
      2. order_value > 0: fixed USD notional per trade.
      3. order_amount: fixed quantity fallback.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.period = int(self.config.get("period", 10))
        self.multiplier = float(self.config.get("multiplier", 3.0))
        self.order_amount = float(self.config.get("order_amount", 0.01))
        self.order_value = float(self.config.get("order_value", 0.0))
        self.size_pct = float(self.config.get("size_pct", 0.0))
        self.allow_short = bool(self.config.get("allow_short", True))

        buf = self.period + 5
        self._highs: deque = deque(maxlen=buf)
        self._lows: deque = deque(maxlen=buf)
        self._closes: deque = deque(maxlen=buf)
        self._prev_direction: int | None = None
        self._position_size: float = 0.0  # signed: + long, - short

    async def _equity_usd(self) -> float | None:
        """Total USD-stable wallet balance, or None if unavailable."""
        try:
            balances = await self.client.get_balances()
            rows = balances.get("result", []) if isinstance(balances, dict) else []
            total = 0.0
            for row in rows:
                symbol = str(
                    row.get("asset_symbol") or row.get("currency") or row.get("asset") or ""
                ).upper()
                if symbol in ("USD", "USDT", "USDC"):
                    total += float(row.get("balance") or row.get("available_balance") or 0)
            return total if total > 0 else None
        except Exception as e:
            logger.warning(f"Strategy {self.strategy_id}: balance fetch failed: {e}")
            return None

    async def _entry_size(self, price: float) -> float:
        if price and price > 0:
            if self.size_pct > 0:
                equity = await self._equity_usd()
                if equity:
                    return (self.size_pct / 100.0) * equity / price
                logger.warning(
                    f"Strategy {self.strategy_id}: size_pct={self.size_pct} configured but "
                    f"equity unavailable — falling back to order_value/order_amount"
                )
            if self.order_value > 0:
                return self.order_value / price
        return self.order_amount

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

        direction = _compute_supertrend(
            list(self._highs), list(self._lows), list(self._closes),
            self.period, self.multiplier,
        )

        if direction is None:
            logger.debug(
                f"Strategy {self.strategy_id}: warming up "
                f"({len(self._closes)}/{self.period + 1} bars)"
            )
            return

        if self._prev_direction is None:
            self._prev_direction = direction
            return

        if direction == 1 and self._prev_direction != 1:
            # close short (if any), then open long — mirrors the backtest flip
            if self._position_size < 0:
                result = await self.buy(-self._position_size)
                if result:
                    self._position_size = 0.0
                logger.info(
                    f"Strategy {self.strategy_id}: CLOSE SHORT @ {price:.2f}"
                )
            qty = await self._entry_size(price)
            result = await self.buy(qty)
            if result:
                self._position_size += qty
            logger.info(f"Strategy {self.strategy_id}: BUY {qty:.6f} @ {price:.2f}")

        elif direction == -1 and self._prev_direction != -1:
            # close long (if any), then open short when allowed
            if self._position_size > 0:
                result = await self.sell(self._position_size)
                if result:
                    self._position_size = 0.0
                logger.info(f"Strategy {self.strategy_id}: CLOSE LONG @ {price:.2f}")
            if self.allow_short and self._position_size == 0:
                qty = await self._entry_size(price)
                result = await self.sell(qty)
                if result:
                    self._position_size -= qty
                logger.info(
                    f"Strategy {self.strategy_id}: SHORT {qty:.6f} @ {price:.2f}"
                )

        self._prev_direction = direction

    async def on_stop(self):
        await self.cancel_all()
