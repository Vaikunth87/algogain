"""
Supertrend Custom Script Strategy
==================================
Upload this file as a custom_script strategy to test the scripting engine.

How it works:
- Maintains a rolling buffer of ATR period + 5 recent prices
- Computes Supertrend direction (uptrend=1 / downtrend=-1) on each tick
- Buys when the trend turns UP; closes the position when it turns DOWN

Config keys (set in strategy config JSON):
  period      : ATR look-back period (default 10)
  multiplier  : ATR multiplier for bands (default 3.0)
  order_amount: Contract size per trade (default 0.01)
"""

import math
from collections import deque


class MyStrategy:

    def __init__(self, ctx):
        self.ctx = ctx
        self.period = int(ctx.config.get("period", 10))
        self.multiplier = float(ctx.config.get("multiplier", 3.0))
        self.order_amount = float(ctx.config.get("order_amount", 0.01))

        buf = self.period + 5
        self._highs = deque(maxlen=buf)
        self._lows = deque(maxlen=buf)
        self._closes = deque(maxlen=buf)
        self._prev_direction = None
        self._position = 0.0

    # ------------------------------------------------------------------

    def _supertrend_direction(self):
        n = len(self._closes)
        if n < self.period + 2:
            return None

        highs = list(self._highs)
        lows = list(self._lows)
        closes = list(self._closes)

        # True Range (skip bar 0, no previous close)
        trs = [max(highs[i] - lows[i],
                   abs(highs[i] - closes[i - 1]),
                   abs(lows[i] - closes[i - 1]))
               for i in range(1, n)]

        # Wilder ATR initialised at bar `period`
        atr = [float("nan")] * n
        atr[self.period] = sum(trs[:self.period]) / self.period
        for i in range(self.period + 1, n):
            atr[i] = (atr[i - 1] * (self.period - 1) + trs[i - 1]) / self.period

        bu = [(highs[i] + lows[i]) / 2 + self.multiplier * atr[i] for i in range(n)]
        bl = [(highs[i] + lows[i]) / 2 - self.multiplier * atr[i] for i in range(n)]

        fu, fl = list(bu), list(bl)
        direction = [1] * n

        for i in range(self.period + 1, n):
            fu[i] = bu[i] if bu[i] < fu[i-1] or closes[i-1] > fu[i-1] else fu[i-1]
            fl[i] = bl[i] if bl[i] > fl[i-1] or closes[i-1] < fl[i-1] else fl[i-1]
            if direction[i-1] == 1:
                direction[i] = 1 if closes[i] >= fl[i] else -1
            else:
                direction[i] = -1 if closes[i] <= fu[i] else 1

        return direction[-1]

    # ------------------------------------------------------------------

    async def on_tick(self):
        price = await self.ctx.get_price()
        if not price:
            return

        # Use ±0.1% as a simple high/low proxy for live ticks
        self._highs.append(price * 1.001)
        self._lows.append(price * 0.999)
        self._closes.append(price)

        direction = self._supertrend_direction()
        if direction is None:
            bars = len(self._closes)
            self.ctx.log(f"Warming up: {bars}/{self.period + 1} bars | price={price:.2f}")
            if self._prev_direction is not None:
                direction = self._prev_direction
            else:
                return

        prev = self._prev_direction
        self._prev_direction = direction

        if prev is None:
            return

        if direction == 1 and prev != 1 and self._position <= 0:
            await self.ctx.buy(self.order_amount)
            self._position += self.order_amount
            self.ctx.log(f"BUY {self.order_amount} @ {price:.2f} [uptrend]")

        elif direction == -1 and prev != -1 and self._position > 0:
            await self.ctx.sell(self._position)
            self.ctx.log(f"SELL {self._position} @ {price:.2f} [downtrend]")
            self._position = 0.0

        else:
            trend_label = "UP" if direction == 1 else "DOWN"
            self.ctx.log(
                f"tick={self.ctx.tick_count} | price={price:.2f} | "
                f"trend={trend_label} | pos={self._position}"
            )

    async def on_stop(self):
        await self.ctx.cancel_all()
