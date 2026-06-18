"""Market Making strategy.

Places buy and sell limit orders around the mid-price with configurable spreads.
Refreshes orders periodically to track price movements.
"""

import logging

from app.services.strategies.base import BaseStrategy

logger = logging.getLogger(__name__)


class MarketMakingStrategy(BaseStrategy):
    """Provide liquidity by quoting bid/ask around the mid-price."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.bid_spread = self.config.get("bid_spread", 0.01)  # 1% default
        self.ask_spread = self.config.get("ask_spread", 0.01)
        self.order_size = self.config.get("order_amount", 1)
        self.refresh_interval = max(1, self.config.get("order_refresh_time", 30) // self.tick_interval)
        self.current_buy_order: dict | None = None
        self.current_sell_order: dict | None = None

    async def on_tick(self):
        # Refresh orders at the configured interval
        if self.tick_count % self.refresh_interval != 0:
            return

        mid_price = await self.get_mid_price()
        if mid_price <= 0:
            logger.warning(f"MM {self.strategy_id}: invalid mid price, skipping")
            return

        # Calculate bid and ask prices
        bid_price = round(mid_price * (1 - self.bid_spread), 1)
        ask_price = round(mid_price * (1 + self.ask_spread), 1)

        # Align to tick size
        bid_price = round(bid_price / self.tick_size) * self.tick_size
        ask_price = round(ask_price / self.tick_size) * self.tick_size

        # Cancel existing orders and place new ones
        await self.cancel_all()

        self.current_buy_order = await self.buy(self.order_size, bid_price)
        self.current_sell_order = await self.sell(self.order_size, ask_price)

        logger.info(f"MM {self.strategy_id}: bid={bid_price} ask={ask_price} mid={mid_price} "
                    f"spread={((ask_price-bid_price)/mid_price*100):.3f}%")

        await self._publish_event("quote_refresh", {
            "mid_price": mid_price,
            "bid_price": bid_price,
            "ask_price": ask_price,
            "spread_pct": round((ask_price - bid_price) / mid_price * 100, 4),
        })

    async def on_stop(self):
        """Cancel all open orders on stop."""
        logger.info(f"MM {self.strategy_id}: cancelling all orders")
        await self.cancel_all()
