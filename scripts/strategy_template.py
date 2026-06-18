"""
Algogain Custom Strategy Template
==================================

Your strategy class must have an `on_tick(self)` method that will be called
periodically (default every 10 seconds). You interact with the exchange
through `self.ctx` (the ScriptContext object).

Available API (self.ctx):
    ctx.symbol          - The trading pair (e.g., "BTCUSD")
    ctx.config          - Your strategy configuration dict
    ctx.is_paper        - Whether this is paper trading
    ctx.tick_count      - Current tick number

    await ctx.get_price()       - Get current mid price
    await ctx.get_last_price()  - Get last traded price
    await ctx.buy(size)         - Market buy
    await ctx.buy(size, price)  - Limit buy
    await ctx.sell(size)        - Market sell
    await ctx.sell(size, price) - Limit sell
    await ctx.cancel_all()      - Cancel all open orders
    ctx.log("message")          - Log a message

Allowed imports:
    math, statistics, decimal, datetime, time, json, csv,
    collections, itertools, functools, typing,
    numpy, pandas, ta, logging

Example below: Simple momentum strategy that buys when price is rising.
"""


class MyStrategy:
    def __init__(self, ctx):
        self.ctx = ctx
        self.prices = []
        self.position = 0
        self.lookback = self.ctx.config.get("lookback", 5)
        self.order_size = self.ctx.config.get("order_amount", 0.001)

    async def on_tick(self):
        price = await self.ctx.get_price()
        self.prices.append(price)
        self.ctx.log(f"Tick {self.ctx.tick_count}: price={price:.2f}")

        # Wait until we have enough data
        if len(self.prices) < self.lookback:
            return

        # Keep only recent prices
        self.prices = self.prices[-self.lookback:]

        # Simple momentum: buy if price trending up, sell if down
        avg_old = sum(self.prices[:-1]) / (len(self.prices) - 1)
        current = self.prices[-1]

        if current > avg_old * 1.001 and self.position <= 0:
            await self.ctx.buy(self.order_size)
            self.position += self.order_size
            self.ctx.log(f"BUY {self.order_size} @ {current:.2f}")

        elif current < avg_old * 0.999 and self.position > 0:
            await self.ctx.sell(self.position)
            self.ctx.log(f"SELL {self.position} @ {current:.2f}")
            self.position = 0

    async def on_stop(self):
        """Called when the strategy is stopped."""
        if self.position > 0:
            self.ctx.log("Closing position on stop")
            await self.ctx.sell(self.position)
