"""Dollar Cost Averaging (DCA) strategy.

Buys a fixed amount at regular intervals, regardless of price.
"""

import logging

from app.services.strategies.base import BaseStrategy

logger = logging.getLogger(__name__)


class DCAStrategy(BaseStrategy):
    """Buy a fixed amount every N seconds."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        # DCA-specific config
        self.order_size = self.config.get("order_amount", 1)  # contracts per order
        self.side = self.config.get("side", "buy")  # 'buy' or 'sell'
        if "interval_ticks" in self.config:
            self.interval_ticks = max(1, int(self.config["interval_ticks"]))
        else:
            self.interval_ticks = max(1, self.config.get("interval_seconds", 3600) // self.tick_interval)
        self.use_limit = self.config.get("use_limit_order", False)
        self.limit_offset = self.config.get("limit_offset_percent", 0.1)  # % below/above mid

    async def on_tick(self):
        # Only execute on the configured interval
        if self.tick_count % self.interval_ticks != 0:
            return

        price = await self.get_last_price()
        if price <= 0:
            logger.warning(f"DCA {self.strategy_id}: invalid price {price}, skipping")
            return

        if self.use_limit:
            if self.side == "buy":
                limit_price = round(price * (1 - self.limit_offset / 100), 1)
            else:
                limit_price = round(price * (1 + self.limit_offset / 100), 1)
            await self._place_order(self.side, self.order_size, limit_price)
        else:
            await self._place_order(self.side, self.order_size)

        logger.info(f"DCA {self.strategy_id}: {self.side} {self.order_size} @ {price}")

    async def on_stop(self):
        await self.cancel_all()
