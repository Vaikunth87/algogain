"""Grid Trading strategy.

Places buy and sell limit orders at predefined price levels,
profiting from price oscillations within a range.
"""

import logging

from app.services.strategies.base import BaseStrategy

logger = logging.getLogger(__name__)


class GridStrategy(BaseStrategy):
    """Place grid of buy/sell orders across a price range."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.upper_price = self.config.get("upper_price", 0)
        self.lower_price = self.config.get("lower_price", 0)
        self.grid_levels = self.config.get("grid_levels", 10)
        self.order_size = self.config.get("order_amount", 1)
        self.grid_orders: list[dict] = []
        self.grid_initialized = False

    async def on_tick(self):
        if not self.grid_initialized:
            await self._setup_grid()
            self.grid_initialized = True
            return

        # Monitor and replace filled orders every tick
        # In production this would check order status and re-place filled ones
        # For MVP, just log status
        if self.tick_count % 6 == 0:  # Every minute at 10s ticks
            try:
                open_orders = await self.client.get_open_orders(self.product_id)
                logger.info(f"Grid {self.strategy_id}: {len(open_orders)} open orders on grid")
                await self._publish_event("grid_status", {
                    "open_orders": len(open_orders),
                    "grid_levels": self.grid_levels,
                })
            except Exception as e:
                logger.warning(f"Grid {self.strategy_id}: failed to check orders: {e}")

    async def _setup_grid(self):
        """Place initial grid of orders."""
        if self.upper_price <= self.lower_price:
            # Auto-set grid around current price
            mid = await self.get_mid_price()
            if mid <= 0:
                raise ValueError("Cannot determine current price for grid setup")
            spread = mid * 0.05  # 5% spread
            self.upper_price = round(mid + spread, 1)
            self.lower_price = round(mid - spread, 1)
            logger.info(f"Grid {self.strategy_id}: auto-set range {self.lower_price} - {self.upper_price}")

        step = (self.upper_price - self.lower_price) / self.grid_levels
        mid_price = await self.get_mid_price()

        # Cancel any existing orders
        await self.cancel_all()

        # Place buy orders below mid price, sell orders above
        for i in range(self.grid_levels + 1):
            price = round(self.lower_price + (step * i), 1)

            # Align to tick size
            price = round(price / self.tick_size) * self.tick_size

            if price < mid_price:
                result = await self.buy(self.order_size, price)
                if result:
                    self.grid_orders.append({"side": "buy", "price": price, "order_id": result.get("id")})
            elif price > mid_price:
                result = await self.sell(self.order_size, price)
                if result:
                    self.grid_orders.append({"side": "sell", "price": price, "order_id": result.get("id")})

        logger.info(f"Grid {self.strategy_id}: placed {len(self.grid_orders)} orders "
                    f"from {self.lower_price} to {self.upper_price}")
        await self._publish_event("grid_setup", {
            "lower": self.lower_price,
            "upper": self.upper_price,
            "levels": self.grid_levels,
            "orders_placed": len(self.grid_orders),
        })

    async def on_stop(self):
        """Cancel all grid orders on stop."""
        logger.info(f"Grid {self.strategy_id}: cancelling all orders")
        await self.cancel_all()
