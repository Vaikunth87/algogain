"""
Heartbeat test strategy — alternates one buy and one sell order on a fixed interval.

Use this to verify the order pipeline works end-to-end. Behavior is fully
deterministic: no signal, no indicators, no surprises.

Config (all optional):
    interval_ticks  - place an order every N ticks (default 3, ~30s at 10s ticks)
    order_size      - contracts per order (default 1)
    max_orders      - stop after this many orders (default 6)
"""


class HeartbeatStrategy:
    def __init__(self, ctx):
        self.ctx = ctx
        self.interval = int(self.ctx.config.get("interval_ticks", 3))
        self.size = int(self.ctx.config.get("order_size", 1))
        self.max_orders = int(self.ctx.config.get("max_orders", 6))
        self.orders_sent = 0
        self.next_side = "buy"

    async def on_tick(self):
        if self.ctx.tick_count == 0:
            return
        if self.ctx.tick_count % self.interval != 0:
            return
        if self.orders_sent >= self.max_orders:
            self.ctx.log(f"Heartbeat done: {self.orders_sent} orders sent. Idle.")
            return

        price = await self.ctx.get_last_price()
        self.ctx.log(
            f"Heartbeat #{self.orders_sent + 1}: {self.next_side.upper()} {self.size} @ ~{price:.2f}"
        )

        if self.next_side == "buy":
            await self.ctx.buy(self.size)
        else:
            await self.ctx.sell(self.size)

        self.orders_sent += 1
        self.next_side = "sell" if self.next_side == "buy" else "buy"
