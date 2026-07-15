"""Bot Manager - handles strategy instance lifecycle.

Supports two execution engines:
1. Custom engine: lightweight asyncio-based strategies (default)
2. Hummingbot engine: full Hummingbot connector via Redis gateway

The engine is selected per-strategy via the `engine` parameter.
Hummingbot engine provides WebSocket data feeds, sophisticated order
management, and reconnection resilience for production use.
"""

import asyncio
import json
import logging
from datetime import datetime, timezone
from uuid import UUID

import redis.asyncio as aioredis

from app.config import get_settings
from app.services.exchange.delta_trading import DeltaTradingClient
from app.services.exchange.coindcx_trading import CoinDCXTradingClient
from app.services.strategies.base import BaseStrategy
from app.services.strategies.bollinger import BollingerStrategy
from app.services.strategies.custom_script import CustomScriptStrategy
from app.services.strategies.dca import DCAStrategy
from app.services.strategies.grid import GridStrategy
from app.services.strategies.market_making import MarketMakingStrategy
from app.services.strategies.rsi import RSIStrategy
from app.services.strategies.supertrend import SupertrendStrategy
from app.services.strategies.trend_v2 import TrendV2Strategy

logger = logging.getLogger(__name__)

STRATEGY_CLASSES: dict[str, type[BaseStrategy]] = {
    "dca": DCAStrategy,
    "grid": GridStrategy,
    "market_making": MarketMakingStrategy,
    "supertrend": SupertrendStrategy,
    "bollinger": BollingerStrategy,
    "rsi": RSIStrategy,
    "trend_v2": TrendV2Strategy,
}

# Maximum concurrent running strategies
MAX_INSTANCES = 20

# Redis channel for Hummingbot gateway commands
HB_COMMAND_CHANNEL = "hummingbot:commands"


class BotInstance:
    """Tracks a running strategy instance."""

    def __init__(self, strategy_id: UUID, strategy: BaseStrategy, task: asyncio.Task):
        self.strategy_id = strategy_id
        self.strategy = strategy
        self.task = task
        self.started_at = datetime.now(timezone.utc)

    @property
    def is_running(self) -> bool:
        return not self.task.done()

    def to_dict(self) -> dict:
        return {
            "strategy_id": str(self.strategy_id),
            "symbol": self.strategy.symbol,
            "strategy_type": type(self.strategy).__name__,
            "is_running": self.is_running,
            "engine": "custom",
            "tick_count": self.strategy.tick_count,
            "trade_count": len(self.strategy.trades),
            "error_count": len(self.strategy.errors),
            "started_at": self.started_at.isoformat(),
        }


class HBProxyInstance:
    """Tracks a strategy running on the Hummingbot gateway."""

    def __init__(self, strategy_id: UUID, strategy_type: str, symbol: str, is_paper: bool):
        self.strategy_id = strategy_id
        self.strategy_type = strategy_type
        self.symbol = symbol
        self.is_paper = is_paper
        self.started_at = datetime.now(timezone.utc)
        self.is_running = True
        self.engine = "hummingbot"
        self.tick_count = 0
        self.trade_count = 0
        self.error_count = 0
        self.trades: list[dict] = []

    def update_from_event(self, event_type: str, data: dict):
        if event_type == "tick":
            self.tick_count = data.get("tick_count", self.tick_count)
            self.trade_count = data.get("trade_count", self.trade_count)
            self.error_count = data.get("error_count", self.error_count)
        elif event_type == "trade":
            self.trade_count += 1
            self.trades.append(data)
            if len(self.trades) > 500:
                self.trades = self.trades[-500:]
        elif event_type == "error":
            self.error_count += 1
        elif event_type == "status" and data.get("status") == "stopped":
            self.is_running = False

    def to_dict(self) -> dict:
        return {
            "strategy_id": str(self.strategy_id),
            "symbol": self.symbol,
            "strategy_type": self.strategy_type,
            "is_running": self.is_running,
            "engine": "hummingbot",
            "tick_count": self.tick_count,
            "trade_count": self.trade_count,
            "error_count": self.error_count,
            "started_at": self.started_at.isoformat(),
        }


class BotManager:
    """Singleton manager for all running strategy instances.

    Supports two engines:
    - "custom": lightweight asyncio strategies (default)
    - "hummingbot": delegates to Hummingbot gateway via Redis
    """

    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._instances: dict[UUID, BotInstance] = {}
            cls._instance._hb_instances: dict[UUID, HBProxyInstance] = {}
        return cls._instance

    @property
    def running_count(self) -> int:
        custom = sum(1 for inst in self._instances.values() if inst.is_running)
        hb = sum(1 for inst in self._hb_instances.values() if inst.is_running)
        return custom + hb

    def get_instance(self, strategy_id: UUID) -> BotInstance | HBProxyInstance | None:
        """Get the most recent active instance for a strategy.

        Prefers running instances. If both exist (engine switch), returns the newer one.
        """
        custom = self._instances.get(strategy_id)
        hb = self._hb_instances.get(strategy_id)

        # If only one exists, return it
        if custom and not hb:
            return custom
        if hb and not custom:
            return hb
        if not custom and not hb:
            return None

        # Both exist — prefer the running one
        if hb.is_running and not custom.is_running:
            return hb
        if custom.is_running and not hb.is_running:
            return custom

        # Both running or both stopped — prefer the one started later
        if hb.started_at >= custom.started_at:
            return hb
        return custom

    async def start_strategy(
        self,
        strategy_id: UUID,
        strategy_type: str,
        symbol: str,
        config: dict,
        api_key: str,
        api_secret: str,
        is_paper: bool = True,
        script_path: str | None = None,
        exchange: str = "delta_exchange",
        engine: str = "custom",
    ) -> BotInstance | HBProxyInstance:
        """Start a new strategy instance.

        Args:
            engine: "custom" for lightweight engine, "hummingbot" for full HB connector.
        """
        # Check if already running
        existing = self.get_instance(strategy_id)
        if existing and (isinstance(existing, HBProxyInstance) and existing.is_running
                         or isinstance(existing, BotInstance) and existing.is_running):
            raise ValueError(f"Strategy {strategy_id} is already running")

        # Clean up stale instances from previous runs
        self._instances.pop(strategy_id, None)
        self._hb_instances.pop(strategy_id, None)

        # Check capacity
        if self.running_count >= MAX_INSTANCES:
            raise ValueError(f"Maximum {MAX_INSTANCES} concurrent strategies reached")

        # Route to Hummingbot engine if requested
        if engine == "hummingbot":
            return await self._start_hb_strategy(
                strategy_id=strategy_id,
                strategy_type=strategy_type,
                symbol=symbol,
                config=config,
                api_key=api_key,
                api_secret=api_secret,
                is_paper=is_paper,
                exchange=exchange,
            )

        # Custom engine (existing behavior)
        if exchange == "coindcx":
            trading_client = CoinDCXTradingClient(
                api_key=api_key,
                api_secret=api_secret,
                paper=is_paper,
            )
        else:
            trading_client = DeltaTradingClient(
                api_key=api_key,
                api_secret=api_secret,
                testnet=is_paper,
            )

        # Create strategy instance
        if strategy_type == "custom_script":
            if not script_path:
                raise ValueError("No script uploaded for custom_script strategy")
            strategy = CustomScriptStrategy(
                strategy_id=strategy_id,
                trading_client=trading_client,
                symbol=symbol,
                config=config,
                is_paper=is_paper,
                script_path=script_path,
            )
        else:
            strategy_cls = STRATEGY_CLASSES.get(strategy_type)
            if strategy_cls is None:
                raise ValueError(f"Unknown strategy type: {strategy_type}. Available: {list(STRATEGY_CLASSES.keys())}")
            strategy = strategy_cls(
                strategy_id=strategy_id,
                trading_client=trading_client,
                symbol=symbol,
                config=config,
                is_paper=is_paper,
            )

        # Run as asyncio task
        task = asyncio.create_task(
            strategy.run(),
            name=f"strategy-{strategy_id}",
        )

        # Handle task completion
        task.add_done_callback(lambda t: self._on_task_done(strategy_id, t))

        instance = BotInstance(strategy_id, strategy, task)
        self._instances[strategy_id] = instance

        logger.info(f"BotManager: started {strategy_type} for {symbol} (id={strategy_id}, paper={is_paper}, engine=custom)")
        return instance

    async def _start_hb_strategy(
        self,
        strategy_id: UUID,
        strategy_type: str,
        symbol: str,
        config: dict,
        api_key: str,
        api_secret: str,
        is_paper: bool,
        exchange: str,
    ) -> HBProxyInstance:
        """Start a strategy on the Hummingbot gateway via Redis."""
        settings = get_settings()
        r = aioredis.from_url(settings.REDIS_URL)

        # Check if the Hummingbot gateway is listening (has subscribers on the command channel)
        num_subscribers = await r.pubsub_numsub(HB_COMMAND_CHANNEL)
        sub_count = num_subscribers.get(HB_COMMAND_CHANNEL, 0) if isinstance(num_subscribers, dict) else 0
        # pubsub_numsub returns list of tuples: [(channel, count)]
        if isinstance(num_subscribers, list):
            sub_count = num_subscribers[0][1] if num_subscribers else 0
        if sub_count == 0:
            await r.aclose()
            raise ValueError(
                "Hummingbot gateway is not running. Start the hummingbot service with "
                "'docker compose up -d hummingbot', or use the Custom Engine instead."
            )

        cmd = {
            "action": "start",
            "strategy_id": str(strategy_id),
            "strategy_type": strategy_type,
            "symbol": symbol,
            "config": config,
            "api_key": api_key,
            "api_secret": api_secret,
            "is_paper": is_paper,
            "exchange": exchange,
        }

        await r.publish(HB_COMMAND_CHANNEL, json.dumps(cmd))
        await r.aclose()

        proxy = HBProxyInstance(strategy_id, strategy_type, symbol, is_paper)
        self._hb_instances[strategy_id] = proxy

        logger.info(f"BotManager: sent start command to Hummingbot gateway for {strategy_type} on {symbol} (id={strategy_id})")
        return proxy

    async def stop_strategy(self, strategy_id: UUID) -> bool:
        """Stop a running strategy (works for both engines)."""
        # Check Hummingbot instances first
        hb_instance = self._hb_instances.get(strategy_id)
        if hb_instance and hb_instance.is_running:
            return await self._stop_hb_strategy(strategy_id)

        # Custom engine
        instance = self._instances.get(strategy_id)
        if instance is None or not instance.is_running:
            return False

        instance.strategy.stop()

        # Wait briefly for graceful shutdown
        try:
            await asyncio.wait_for(asyncio.shield(instance.task), timeout=10)
        except asyncio.TimeoutError:
            instance.task.cancel()
            logger.warning(f"BotManager: force-cancelled strategy {strategy_id}")

        logger.info(f"BotManager: stopped strategy {strategy_id}")
        return True

    async def _stop_hb_strategy(self, strategy_id: UUID) -> bool:
        """Stop a strategy running on the Hummingbot gateway."""
        settings = get_settings()
        r = aioredis.from_url(settings.REDIS_URL)

        cmd = {
            "action": "stop",
            "strategy_id": str(strategy_id),
        }
        await r.publish(HB_COMMAND_CHANNEL, json.dumps(cmd))
        await r.aclose()

        hb_instance = self._hb_instances.get(strategy_id)
        if hb_instance:
            hb_instance.is_running = False

        logger.info(f"BotManager: sent stop command to Hummingbot gateway for {strategy_id}")
        return True

    def get_status(self, strategy_id: UUID) -> dict | None:
        """Get the status of a strategy instance."""
        instance = self.get_instance(strategy_id)
        if instance is None:
            return None
        return instance.to_dict()

    def get_all_status(self) -> list[dict]:
        """Get status of all strategy instances (both engines)."""
        custom = [inst.to_dict() for inst in self._instances.values()]
        hb = [inst.to_dict() for inst in self._hb_instances.values()]
        return custom + hb

    def get_trades(self, strategy_id: UUID) -> list[dict]:
        """Get trades from a running strategy (both engines)."""
        hb = self._hb_instances.get(strategy_id)
        if hb is not None:
            return hb.trades
        instance = self._instances.get(strategy_id)
        if instance is None:
            return []
        return instance.strategy.trades

    async def start_hb_event_listener(self):
        """Background task: subscribe to Redis strategy:events and update HB proxy instances."""
        settings = get_settings()
        while True:
            try:
                r = aioredis.from_url(settings.REDIS_URL)
                pubsub = r.pubsub()
                await pubsub.subscribe("strategy:events")
                logger.info("BotManager: HB event listener connected to Redis")
                async for message in pubsub.listen():
                    if message["type"] != "message":
                        continue
                    try:
                        data = message["data"]
                        if isinstance(data, bytes):
                            data = data.decode()
                        event = json.loads(data)
                        if event.get("source") != "hummingbot":
                            continue
                        sid_str = event.get("strategy_id", "")
                        try:
                            sid = UUID(sid_str)
                        except Exception:
                            continue
                        proxy = self._hb_instances.get(sid)
                        if proxy:
                            proxy.update_from_event(event.get("type", ""), event.get("data", {}))
                    except Exception as e:
                        logger.debug(f"BotManager: HB event parse error: {e}")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning(f"BotManager: HB event listener error: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)

    def _on_task_done(self, strategy_id: UUID, task: asyncio.Task):
        """Callback when a strategy task completes."""
        if task.cancelled():
            logger.info(f"BotManager: strategy {strategy_id} cancelled")
        elif task.exception():
            logger.error(f"BotManager: strategy {strategy_id} crashed: {task.exception()}")
        else:
            logger.info(f"BotManager: strategy {strategy_id} finished")

    async def shutdown_all(self, timeout: float = 10.0):
        """Cancel and await all running custom strategies. Called on app shutdown."""
        tasks = []
        for instance in self._instances.values():
            if instance.task.done():
                continue
            instance.strategy.stop()
            instance.task.cancel()
            tasks.append(instance.task)
        if not tasks:
            return
        logger.info(f"BotManager: shutting down {len(tasks)} running strategies")
        try:
            await asyncio.wait(tasks, timeout=timeout)
        except Exception as e:
            logger.warning(f"BotManager: shutdown wait error: {e}")
        logger.info("BotManager: shutdown complete")


# Global instance
bot_manager = BotManager()
