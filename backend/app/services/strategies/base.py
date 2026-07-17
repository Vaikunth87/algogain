"""Base strategy class that all trading strategies inherit from."""

import asyncio
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID, uuid4

import redis.asyncio as aioredis

from app.config import get_settings
settings = get_settings()
logger = logging.getLogger(__name__)

# Short prefix for each strategy type used in client order IDs
_TYPE_PREFIX = {
    "DCAStrategy": "DCA",
    "GridStrategy": "GRI",
    "MarketMakingStrategy": "MM",
    "SupertrendStrategy": "ST",
    "CustomScriptStrategy": "CS",
}


class BaseStrategy(ABC):
    """Base class for all trading strategies.

    Subclasses implement on_tick() which is called periodically.
    The base class handles the run loop, event publishing, and lifecycle.

    Works with any trading client that implements:
    get_product(symbol), get_ticker(symbol), get_orderbook(product_id),
    place_order(...), cancel_all_orders(product_id)
    """

    def __init__(
        self,
        strategy_id: UUID,
        trading_client: any,  # DeltaTradingClient or CoinDCXTradingClient
        symbol: str,
        config: dict,
        is_paper: bool = True,
    ):
        self.strategy_id = strategy_id
        self.client = trading_client
        self.symbol = symbol
        self.config = config
        self.is_paper = is_paper

        self.product_id: int | None = None
        self.product_info: dict = {}
        self.tick_size: float = 0.5
        self.running = False
        self.tick_count = 0
        self.trades: list[dict] = []
        self.errors: list[str] = []

        # Tick interval in seconds (configurable per strategy)
        self.tick_interval = config.get("tick_interval", 10)

    async def initialize(self):
        """Look up product info from Delta Exchange."""
        product = await self.client.get_product(self.symbol)
        if not product:
            raise ValueError(f"Product {self.symbol} not found on Delta Exchange")
        self.product_id = product["id"]
        self.product_info = product
        self.tick_size = float(product.get("tick_size", 0.5))
        logger.info(f"Strategy {self.strategy_id}: initialized for {self.symbol} (product_id={self.product_id})")

    async def run(self):
        """Main run loop. Calls on_tick() periodically."""
        self.running = True
        try:
            await self.initialize()
            await self._publish_event("status", {"status": "running"})

            logger.info(f"Strategy {self.strategy_id}: starting run loop (tick_interval={self.tick_interval}s)")

            while self.running:
                self.tick_count += 1
                try:
                    await self.on_tick()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    error_msg = f"Tick {self.tick_count} error: {str(e)}"
                    logger.error(f"Strategy {self.strategy_id}: {error_msg}")
                    self.errors.append(error_msg)
                    await self._publish_event("error", {"message": error_msg, "tick": self.tick_count})
                    if len(self.errors) > 10:
                        logger.error(f"Strategy {self.strategy_id}: too many errors, stopping")
                        break

                await asyncio.sleep(self.tick_interval)
        except asyncio.CancelledError:
            logger.info(f"Strategy {self.strategy_id}: cancelled")
        finally:
            self.running = False
            try:
                await asyncio.wait_for(self.on_stop(), timeout=5)
            except Exception as e:
                logger.warning(f"Strategy {self.strategy_id}: on_stop error/timeout: {e}")
            try:
                await asyncio.wait_for(
                    self._publish_event("status", {"status": "stopped"}),
                    timeout=2,
                )
            except Exception:
                pass
            logger.info(f"Strategy {self.strategy_id}: stopped after {self.tick_count} ticks")

    def stop(self):
        """Signal the strategy to stop."""
        self.running = False

    @abstractmethod
    async def on_tick(self):
        """Called every tick_interval seconds. Implement strategy logic here."""
        ...

    async def on_stop(self):
        """Called when strategy stops. Override to cancel orders, clean up, etc."""
        pass

    # -- Helpers for subclasses --

    async def get_mid_price(self) -> float:
        """Get the current mid price from the orderbook."""
        ob = await self.client.get_orderbook(self.product_id)
        best_bid = float(ob.get("buy", [{}])[0].get("price", 0)) if ob.get("buy") else 0
        best_ask = float(ob.get("sell", [{}])[0].get("price", 0)) if ob.get("sell") else 0
        if best_bid and best_ask:
            return (best_bid + best_ask) / 2
        # Fallback to ticker
        ticker = await self.client.get_ticker(self.symbol)
        return float(ticker.get("mark_price", ticker.get("close", 0)))

    async def get_last_price(self) -> float:
        """Get the last traded price."""
        ticker = await self.client.get_ticker(self.symbol)
        return float(ticker.get("close", ticker.get("mark_price", 0)))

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
        """Position size from config: size_pct of equity > order_value USD > order_amount."""
        size_pct = float(self.config.get("size_pct", 0.0))
        order_value = float(self.config.get("order_value", 0.0))
        order_amount = float(self.config.get("order_amount", 0.01))
        if price and price > 0:
            if size_pct > 0:
                equity = await self._equity_usd()
                if equity:
                    return (size_pct / 100.0) * equity / price
                logger.warning(
                    f"Strategy {self.strategy_id}: size_pct={size_pct} configured but "
                    f"equity unavailable — falling back to order_value/order_amount"
                )
            if order_value > 0:
                return order_value / price
        return order_amount

    async def buy(self, size: float, price: float | None = None) -> dict | None:
        """Place a buy order. Market if price is None, limit otherwise."""
        return await self._place_order("buy", size, price)

    async def sell(self, size: float, price: float | None = None) -> dict | None:
        """Place a sell order. Market if price is None, limit otherwise."""
        return await self._place_order("sell", size, price)

    def _next_order_id(self) -> str:
        """Generate a unique, traceable client order ID."""
        prefix = _TYPE_PREFIX.get(type(self).__name__, "AG")
        sid_short = str(self.strategy_id).replace("-", "")[:8].upper()
        rand = uuid4().hex[:6].upper()
        return f"AG-{prefix}-{sid_short}-{rand}"

    async def _place_order(self, side: str, size: float, price: float | None = None) -> dict | None:
        """Place an order, record it in memory and persist to the database.

        Paper strategies run in one of two modes (config.paper_mode):
          - "simulated" (default): the fill is synthesized locally at the current
            market price — no exchange call, so it always works and is clean for
            demos.
          - "testnet": the order is routed to the exchange testnet (the client is
            already constructed in testnet mode for paper strategies).
        Live strategies always route to the real exchange.
        """
        order_type = "limit_order" if price else "market_order"
        client_order_id = self._next_order_id()
        contract_size = max(1, round(size))
        paper_mode = self.config.get("paper_mode", "simulated")
        simulated = self.is_paper and paper_mode == "simulated"

        try:
            if simulated:
                # local fill at the limit price, or the current market price
                fill_price = price
                if fill_price is None:
                    fill_price = await self.get_last_price()
                executed_price = float(fill_price or 0)
                exchange_order_id = f"SIM-{client_order_id}"
                result = {"id": exchange_order_id, "average_fill_price": executed_price,
                          "simulated": True}
            else:
                result = await self.client.place_order(
                    product_id=self.product_id,
                    side=side,
                    size=contract_size,
                    order_type=order_type,
                    limit_price=price,
                )
                executed_price = price or float(result.get("average_fill_price", 0))
                exchange_order_id = str(result.get("id", ""))

            executed_at = datetime.now(timezone.utc)
            trade = {
                "strategy_id": str(self.strategy_id),
                "exchange": "delta_exchange",
                "trading_pair": self.symbol,
                "side": side,
                "price": executed_price,
                "quantity": contract_size,
                "order_id": client_order_id,
                "exchange_order_id": exchange_order_id,
                "order_type": order_type,
                "is_paper": self.is_paper,
                "simulated": simulated,
                "executed_at": executed_at.isoformat(),
            }
            self.trades.append(trade)
            await self._publish_event("trade", trade)
            await self._persist_trade(side, executed_price, contract_size, client_order_id, executed_at)
            self._notify_trade(side, contract_size, executed_price)
            return result

        except Exception as e:
            error_msg = f"Order failed: {side} {contract_size} contracts @ {price}: {e}"
            logger.error(f"Strategy {self.strategy_id}: {error_msg}")
            self.errors.append(error_msg)
            await self._publish_event("error", {"message": error_msg, "side": side, "size": contract_size})
            return None

    def _notify_trade(self, side: str, size, price: float) -> None:
        """Fire a Telegram notification for a filled trade (fire-and-forget)."""
        try:
            from app.services.telegram import send_telegram, format_trade, is_configured
            if not is_configured():
                return
            name = self.config.get("strategy_name") or type(self).__name__
            msg = format_trade(name, side, size, price, self.symbol, self.is_paper)
            asyncio.create_task(send_telegram(msg))
        except Exception as e:
            logger.debug(f"Trade notification skipped: {e}")

    async def _persist_trade(
        self,
        side: str,
        price: float,
        quantity: float,
        order_id: str,
        executed_at: datetime,
    ) -> None:
        """Persist a filled trade to the database for the order log."""
        try:
            from app.core.database import async_session
            from app.models.trade import Trade

            record = Trade(
                strategy_id=self.strategy_id,
                exchange="delta_exchange",
                trading_pair=self.symbol,
                side=side,
                price=Decimal(str(round(price, 8))),
                quantity=Decimal(str(round(quantity, 8))),
                order_id=order_id,
                is_paper=self.is_paper,
                executed_at=executed_at,
            )
            async with async_session() as db:
                db.add(record)
                await db.commit()
        except Exception as e:
            logger.warning(f"Strategy {self.strategy_id}: failed to persist trade: {e}")

    async def cancel_all(self):
        """Cancel all open orders for this product."""
        if self.product_id:
            await self.client.cancel_all_orders(self.product_id)

    async def _publish_event(self, event_type: str, data: dict):
        """Publish a strategy event to Redis Pub/Sub."""
        try:
            r = aioredis.from_url(settings.REDIS_URL)
            import json
            payload = json.dumps({
                "type": event_type,
                "strategy_id": str(self.strategy_id),
                "data": data,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            })
            await r.publish(f"strategy:{self.strategy_id}", payload)
            # Also publish to a global channel for dashboard
            await r.publish("strategy:events", payload)
            await r.aclose()
        except Exception as e:
            logger.warning(f"Failed to publish event: {e}")
