"""Hummingbot Gateway Service.

Listens for commands on Redis and manages Hummingbot strategy instances.
The backend sends start/stop commands via Redis; this service spawns
Hummingbot connectors and strategies, forwarding trade events back
to Redis Pub/Sub for the frontend.

Architecture:
  Backend -> Redis cmd channel -> HB Gateway -> Hummingbot instances
  Hummingbot instances -> Redis Pub/Sub -> Backend WebSocket -> Frontend
"""

import asyncio
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, Optional
from uuid import UUID

import redis.asyncio as aioredis
import yaml

# ── Logging ───────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("hb_gateway")

# ── Config ────────────────────────────────────────────────────────────
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
COMMAND_CHANNEL = "hummingbot:commands"
EVENT_CHANNEL_PREFIX = "strategy:"
GLOBAL_EVENT_CHANNEL = "strategy:events"


class HBInstance:
    """Wraps a running Hummingbot strategy."""

    def __init__(self, strategy_id: str, config: dict):
        self.strategy_id = strategy_id
        self.config = config
        self.started_at = datetime.now(timezone.utc)
        self.task: Optional[asyncio.Task] = None
        self.connector = None
        self.running = False
        self.tick_count = 0
        self.trade_count = 0
        self.error_count = 0

    def to_dict(self) -> dict:
        return {
            "strategy_id": self.strategy_id,
            "is_running": self.running,
            "tick_count": self.tick_count,
            "trade_count": self.trade_count,
            "error_count": self.error_count,
            "started_at": self.started_at.isoformat(),
            "strategy_type": self.config.get("strategy_type", "unknown"),
            "symbol": self.config.get("symbol", ""),
        }


class HBGateway:
    """Manages Hummingbot connector instances via Redis commands."""

    def __init__(self):
        self._instances: Dict[str, HBInstance] = {}
        self._redis: Optional[aioredis.Redis] = None
        self._running = True

    async def start(self):
        """Main entry point — connect to Redis, listen for commands."""
        logger.info("Hummingbot Gateway starting...")
        self._redis = aioredis.from_url(REDIS_URL, decode_responses=True)

        # Verify Redis connection
        await self._redis.ping()
        logger.info(f"Connected to Redis at {REDIS_URL}")

        # Subscribe to command channel
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(COMMAND_CHANNEL)
        logger.info(f"Listening on {COMMAND_CHANNEL}")

        # Publish gateway ready event
        await self._publish_gateway_event("gateway_ready", {})

        try:
            async for message in pubsub.listen():
                if not self._running:
                    break
                if message["type"] != "message":
                    continue

                try:
                    cmd = json.loads(message["data"])
                    await self._handle_command(cmd)
                except json.JSONDecodeError:
                    logger.warning(f"Invalid JSON in command: {message['data']}")
                except Exception as e:
                    logger.error(f"Error handling command: {e}", exc_info=True)
        except asyncio.CancelledError:
            pass
        finally:
            await self._shutdown()

    async def _handle_command(self, cmd: dict):
        """Route a command from Redis."""
        action = cmd.get("action")
        strategy_id = cmd.get("strategy_id")

        logger.info(f"Received command: {action} for {strategy_id}")

        if action == "start":
            await self._start_strategy(cmd)
        elif action == "stop":
            await self._stop_strategy(strategy_id)
        elif action == "status":
            await self._report_status(strategy_id)
        elif action == "status_all":
            await self._report_all_status()
        elif action == "ping":
            await self._publish_gateway_event("pong", {"timestamp": time.time()})
        else:
            logger.warning(f"Unknown command action: {action}")

    async def _start_strategy(self, cmd: dict):
        """Start a new Hummingbot strategy instance."""
        strategy_id = cmd["strategy_id"]
        strategy_type = cmd.get("strategy_type", "")
        symbol = cmd.get("symbol", "")
        api_key = cmd.get("api_key", "")
        api_secret = cmd.get("api_secret", "")
        is_paper = cmd.get("is_paper", True)
        config = cmd.get("config", {})
        exchange = cmd.get("exchange", "delta_exchange")

        # Check if already running
        existing = self._instances.get(strategy_id)
        if existing and existing.running:
            await self._publish_strategy_event(strategy_id, "error", {
                "message": f"Strategy {strategy_id} is already running"
            })
            return

        # Create instance
        instance = HBInstance(strategy_id, {
            "strategy_type": strategy_type,
            "symbol": symbol,
            "is_paper": is_paper,
            "exchange": exchange,
            **config,
        })

        # Always use mainnet for market data — paper mode just skips real order placement
        domain = "india"

        # Start the strategy in a background task
        instance.task = asyncio.create_task(
            self._run_hb_strategy(
                instance=instance,
                strategy_type=strategy_type,
                symbol=symbol,
                api_key=api_key,
                api_secret=api_secret,
                domain=domain,
                config=config,
            ),
            name=f"hb-{strategy_id}",
        )

        self._instances[strategy_id] = instance
        logger.info(f"Started Hummingbot strategy {strategy_id}: {strategy_type} on {symbol}")

    async def _run_hb_strategy(
        self,
        instance: HBInstance,
        strategy_type: str,
        symbol: str,
        api_key: str,
        api_secret: str,
        domain: str,
        config: dict,
    ):
        """Run a Hummingbot strategy using the Delta Exchange connector."""
        instance.running = True
        strategy_id = instance.strategy_id

        try:
            # Import Hummingbot components
            from hummingbot.connector.exchange.delta_exchange.delta_exchange_exchange import (
                DeltaExchangeExchange,
            )
            from hummingbot.client.config.client_config_map import ClientConfigMap
            from hummingbot.client.config.config_helpers import ClientConfigAdapter

            # Create a minimal client config
            client_config = ClientConfigAdapter(ClientConfigMap())

            is_paper = instance.config.get("is_paper", True)

            # Create the Delta Exchange connector
            # For paper mode: trading_required=False → only public market data feeds start,
            # skipping authenticated user stream and trading rules (which need valid API keys)
            connector = DeltaExchangeExchange(
                client_config_map=client_config,
                delta_exchange_api_key=api_key,
                delta_exchange_api_secret=api_secret,
                trading_pairs=[symbol],
                trading_required=not is_paper,
                domain=domain,
            )
            instance.connector = connector

            await self._publish_strategy_event(strategy_id, "status", {"status": "starting"})

            # Start the connector
            await connector.start_network()
            await self._publish_strategy_event(strategy_id, "status", {"status": "running"})

            logger.info(f"Strategy {strategy_id}: connector started for {symbol} on {domain}")

            # Run strategy logic based on type
            # interval_seconds controls how often a DCA buy fires — use it as tick cadence
            tick_interval = config.get("interval_seconds", config.get("tick_interval", 10))

            while instance.running:
                instance.tick_count += 1
                try:
                    await self._execute_strategy_tick(
                        instance=instance,
                        connector=connector,
                        strategy_type=strategy_type,
                        symbol=symbol,
                        config=config,
                    )
                except Exception as e:
                    instance.error_count += 1
                    error_msg = f"Tick {instance.tick_count} error: {str(e)}"
                    logger.error(f"Strategy {strategy_id}: {error_msg}")
                    await self._publish_strategy_event(strategy_id, "error", {
                        "message": error_msg,
                        "tick": instance.tick_count,
                    })
                    if instance.error_count > 10:
                        logger.error(f"Strategy {strategy_id}: too many errors, stopping")
                        break

                # Publish tick heartbeat so the backend can track progress
                await self._publish_strategy_event(strategy_id, "tick", {
                    "tick_count": instance.tick_count,
                    "trade_count": instance.trade_count,
                    "error_count": instance.error_count,
                })

                await asyncio.sleep(tick_interval)

        except asyncio.CancelledError:
            logger.info(f"Strategy {strategy_id}: cancelled")
        except Exception as e:
            logger.error(f"Strategy {strategy_id}: fatal error: {e}", exc_info=True)
            await self._publish_strategy_event(strategy_id, "error", {
                "message": f"Fatal error: {str(e)}"
            })
        finally:
            instance.running = False
            if instance.connector:
                try:
                    await instance.connector.stop_network()
                except Exception:
                    pass
            await self._publish_strategy_event(strategy_id, "status", {"status": "stopped"})
            logger.info(f"Strategy {strategy_id}: stopped after {instance.tick_count} ticks")

    async def _execute_strategy_tick(
        self,
        instance: HBInstance,
        connector: Any,
        strategy_type: str,
        symbol: str,
        config: dict,
    ):
        """Execute one tick of strategy logic using the Hummingbot connector."""
        strategy_id = instance.strategy_id

        # Get current mid price — order book may not be populated yet on early ticks
        mid_price = None
        try:
            mid_price = connector.get_mid_price(symbol)
            if mid_price is None or float(mid_price) <= 0:
                order_book = connector.get_order_book(symbol)
                if order_book:
                    best_bid = order_book.get_price(True)
                    best_ask = order_book.get_price(False)
                    if best_bid and best_ask:
                        mid_price = (float(best_bid) + float(best_ask)) / 2
        except Exception:
            pass  # order book not yet populated; will retry next tick

        # For paper trading: fall back to Binance public API if connector has no price
        # (happens when the symbol doesn't exist on the configured exchange)
        if (mid_price is None or float(mid_price) <= 0) and instance.config.get("is_paper", True):
            mid_price = await self._fetch_public_price(symbol)

        if mid_price is None or float(mid_price) <= 0:
            logger.info(f"Strategy {strategy_id}: mid_price unavailable for {symbol} (tick {instance.tick_count}), skipping tick")
            return

        if strategy_type == "dca":
            await self._tick_dca(instance, connector, symbol, mid_price, config)
        elif strategy_type == "grid":
            await self._tick_grid(instance, connector, symbol, mid_price, config)
        elif strategy_type == "market_making":
            await self._tick_market_making(instance, connector, symbol, mid_price, config)
        elif strategy_type == "supertrend":
            await self._tick_supertrend(instance, connector, symbol, mid_price, config)
        else:
            logger.warning(f"Strategy {strategy_id}: unknown type {strategy_type}")

    async def _tick_dca(self, instance, connector, symbol, price, config):
        """DCA strategy: buy fixed amount at regular intervals."""
        # When interval_seconds is set, tick_interval already controls timing — buy every tick
        interval = config.get("interval", 1 if "interval_seconds" in config else 60)
        order_amount = Decimal(str(config.get("order_amount", 1)))
        side = config.get("side", "buy")

        if instance.tick_count % max(1, interval) != 0:
            return

        is_paper = instance.config.get("is_paper", True)
        OrderType = __import__("hummingbot.core.data_type.common", fromlist=["OrderType"]).OrderType

        # Only submit real orders in live mode; paper trades are recorded locally
        if not is_paper:
            if side == "buy":
                connector.buy(symbol, order_amount, OrderType.MARKET, Decimal(str(price)))
            else:
                connector.sell(symbol, order_amount, OrderType.MARKET, Decimal(str(price)))

        trade = {
            "strategy_id": instance.strategy_id,
            "exchange": "delta_exchange",
            "trading_pair": symbol,
            "side": side,
            "price": float(price),
            "quantity": float(order_amount),
            "order_type": "market",
            "is_paper": is_paper,
            "executed_at": datetime.now(timezone.utc).isoformat(),
        }
        instance.trade_count += 1
        await self._publish_strategy_event(instance.strategy_id, "trade", trade)

    async def _tick_grid(self, instance, connector, symbol, price, config):
        """Grid strategy: place buy/sell orders at grid levels."""
        upper_price = float(config.get("upper_price", price * 1.05))
        lower_price = float(config.get("lower_price", price * 0.95))
        num_levels = int(config.get("num_levels", 5))
        order_amount = Decimal(str(config.get("order_amount", 1)))

        # Only re-place grid every N ticks
        refresh_interval = config.get("refresh_interval", 30)
        if instance.tick_count % max(1, refresh_interval) != 1:
            return

        is_paper = instance.config.get("is_paper", True)
        if not is_paper:
            for order_id in list(connector.in_flight_orders.keys()):
                connector.cancel(symbol, order_id)

        # Calculate grid levels
        if num_levels < 2:
            return
        step = (upper_price - lower_price) / (num_levels - 1)
        levels = [lower_price + i * step for i in range(num_levels)]

        OrderType = __import__("hummingbot.core.data_type.common", fromlist=["OrderType"]).OrderType

        if not is_paper:
            for level in levels:
                if level < price:
                    connector.buy(symbol, order_amount, OrderType.LIMIT, Decimal(str(level)))
                elif level > price:
                    connector.sell(symbol, order_amount, OrderType.LIMIT, Decimal(str(level)))

        await self._publish_strategy_event(instance.strategy_id, "grid_refresh", {
            "levels": len(levels),
            "lower": lower_price,
            "upper": upper_price,
            "mid_price": float(price),
        })

    async def _tick_market_making(self, instance, connector, symbol, price, config):
        """Market making: place bid/ask around mid price."""
        bid_spread = float(config.get("bid_spread", 0.001))
        ask_spread = float(config.get("ask_spread", 0.001))
        order_amount = Decimal(str(config.get("order_amount", 1)))
        refresh_time = config.get("refresh_time", 15)

        if instance.tick_count % max(1, refresh_time) != 1:
            return

        is_paper = instance.config.get("is_paper", True)
        OrderType = __import__("hummingbot.core.data_type.common", fromlist=["OrderType"]).OrderType

        bid_price = Decimal(str(price * (1 - bid_spread)))
        ask_price = Decimal(str(price * (1 + ask_spread)))

        if not is_paper:
            for order_id in list(connector.in_flight_orders.keys()):
                connector.cancel(symbol, order_id)
            connector.buy(symbol, order_amount, OrderType.LIMIT, bid_price)
            connector.sell(symbol, order_amount, OrderType.LIMIT, ask_price)

        await self._publish_strategy_event(instance.strategy_id, "mm_refresh", {
            "bid_price": float(bid_price),
            "ask_price": float(ask_price),
            "mid_price": float(price),
            "spread": bid_spread + ask_spread,
        })

    async def _tick_supertrend(self, instance: HBInstance, connector: Any, symbol: str, price: float, config: dict):
        """Supertrend strategy: buy on uptrend cross, sell on downtrend cross."""
        period = int(config.get("period", 10))
        multiplier = float(config.get("multiplier", 3.0))
        order_amount = Decimal(str(config.get("order_amount", 1)))
        strategy_id = instance.strategy_id

        # Maintain rolling price buffer on the instance
        if not hasattr(instance, "_st_prices"):
            from collections import deque
            instance._st_prices = deque(maxlen=period + 5)
            instance._st_prev_dir = None
            instance._st_position = Decimal("0")

        instance._st_prices.append(price)
        prices = list(instance._st_prices)

        if len(prices) < period + 1:
            return

        import math
        highs = [p * 1.001 for p in prices]
        lows = [p * 0.999 for p in prices]
        closes = prices

        # True Range
        trs = [max(highs[i] - lows[i],
                   abs(highs[i] - closes[i - 1]),
                   abs(lows[i] - closes[i - 1]))
               for i in range(1, len(closes))]
        atr = sum(trs[-period:]) / period

        hl2 = (highs[-1] + lows[-1]) / 2.0
        upper = hl2 + multiplier * atr
        lower = hl2 - multiplier * atr

        direction = 1 if closes[-1] > upper else (-1 if closes[-1] < lower else None)
        if direction is None:
            direction = instance._st_prev_dir or 1

        prev_dir = instance._st_prev_dir
        instance._st_prev_dir = direction

        if prev_dir is None:
            return

        OrderType = __import__("hummingbot.core.data_type.common", fromlist=["OrderType"]).OrderType
        order_id = f"AG-ST-{strategy_id[:8]}-{instance.tick_count:05d}"

        if direction == 1 and prev_dir != 1 and instance._st_position <= 0:
            connector.buy(symbol, order_amount, OrderType.MARKET, Decimal(str(price)))
            instance._st_position += order_amount
            instance.trade_count += 1
            trade = {
                "strategy_id": strategy_id,
                "exchange": "delta_exchange",
                "trading_pair": symbol,
                "side": "buy",
                "price": price,
                "quantity": float(order_amount),
                "order_id": order_id,
                "order_type": "market",
                "is_paper": instance.config.get("is_paper", True),
                "executed_at": datetime.now(timezone.utc).isoformat(),
            }
            await self._publish_strategy_event(strategy_id, "trade", trade)
            logger.info(f"Strategy {strategy_id}: ST BUY {order_amount} @ {price:.2f}")

        elif direction == -1 and prev_dir != -1 and instance._st_position > 0:
            sell_qty = instance._st_position
            connector.sell(symbol, sell_qty, OrderType.MARKET, Decimal(str(price)))
            instance._st_position = Decimal("0")
            instance.trade_count += 1
            trade = {
                "strategy_id": strategy_id,
                "exchange": "delta_exchange",
                "trading_pair": symbol,
                "side": "sell",
                "price": price,
                "quantity": float(sell_qty),
                "order_id": order_id,
                "order_type": "market",
                "is_paper": instance.config.get("is_paper", True),
                "executed_at": datetime.now(timezone.utc).isoformat(),
            }
            await self._publish_strategy_event(strategy_id, "trade", trade)
            logger.info(f"Strategy {strategy_id}: ST SELL {sell_qty} @ {price:.2f}")

    async def _fetch_public_price(self, symbol: str) -> Optional[float]:
        """Fetch live price from Binance public API — used as paper-trade price source
        when the symbol doesn't exist on the configured exchange."""
        import aiohttp
        clean = symbol.replace("-", "").upper()
        # Convert USD suffix to USDT for Binance (BTCUSD → BTCUSDT)
        if clean.endswith("USD") and not clean.endswith("USDT"):
            binance_sym = clean[:-3] + "USDT"
        else:
            binance_sym = clean
        url = f"https://api.binance.com/api/v3/ticker/price?symbol={binance_sym}"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        price = float(data.get("price", 0))
                        if price > 0:
                            return price
        except Exception as e:
            logger.debug(f"Binance price fallback failed for {binance_sym}: {e}")
        return None

    async def _stop_strategy(self, strategy_id: str):
        """Stop a running strategy."""
        instance = self._instances.get(strategy_id)
        if not instance or not instance.running:
            await self._publish_strategy_event(strategy_id, "error", {
                "message": f"Strategy {strategy_id} is not running"
            })
            return

        instance.running = False
        if instance.task and not instance.task.done():
            instance.task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(instance.task), timeout=10)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass

        logger.info(f"Stopped strategy {strategy_id}")

    async def _report_status(self, strategy_id: str):
        """Report status of a single strategy."""
        instance = self._instances.get(strategy_id)
        if instance:
            await self._publish_response(strategy_id, "status_response", instance.to_dict())
        else:
            await self._publish_response(strategy_id, "status_response", {
                "strategy_id": strategy_id,
                "is_running": False,
                "error": "Not found",
            })

    async def _report_all_status(self):
        """Report status of all strategies."""
        statuses = [inst.to_dict() for inst in self._instances.values()]
        await self._publish_gateway_event("status_all_response", {"instances": statuses})

    async def _publish_strategy_event(self, strategy_id: str, event_type: str, data: dict):
        """Publish a strategy event to Redis (same format as custom engine)."""
        payload = json.dumps({
            "type": event_type,
            "strategy_id": strategy_id,
            "source": "hummingbot",
            "data": data,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        await self._redis.publish(f"{EVENT_CHANNEL_PREFIX}{strategy_id}", payload)
        await self._redis.publish(GLOBAL_EVENT_CHANNEL, payload)

    async def _publish_response(self, strategy_id: str, event_type: str, data: dict):
        """Publish a response to a command."""
        payload = json.dumps({
            "type": event_type,
            "strategy_id": strategy_id,
            "data": data,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        await self._redis.publish(f"hummingbot:responses:{strategy_id}", payload)

    async def _publish_gateway_event(self, event_type: str, data: dict):
        """Publish a gateway-level event."""
        payload = json.dumps({
            "type": event_type,
            "data": data,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        await self._redis.publish("hummingbot:gateway", payload)

    async def _shutdown(self):
        """Gracefully stop all strategies and close Redis."""
        logger.info("Shutting down gateway...")
        for sid, instance in self._instances.items():
            if instance.running:
                instance.running = False
                if instance.task and not instance.task.done():
                    instance.task.cancel()

        # Wait for all tasks to finish
        tasks = [inst.task for inst in self._instances.values() if inst.task and not inst.task.done()]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        if self._redis:
            await self._redis.aclose()
        logger.info("Gateway shut down complete")


async def main():
    gateway = HBGateway()

    # Handle graceful shutdown
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: setattr(gateway, '_running', False))

    await gateway.start()


if __name__ == "__main__":
    asyncio.run(main())
