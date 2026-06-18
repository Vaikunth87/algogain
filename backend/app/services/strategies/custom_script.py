"""Custom script strategy - executes user-uploaded Python scripts."""

import importlib.util
import logging
import sys
from pathlib import Path
from uuid import UUID

from app.services.strategies.base import BaseStrategy
from app.services.strategies.script_validator import validate_script_file, ScriptValidationError
from app.services.exchange.delta_trading import DeltaTradingClient

logger = logging.getLogger(__name__)


class ScriptContext:
    """API surface exposed to user scripts.

    User scripts interact with the exchange through this context object
    rather than having direct access to internals.
    """

    def __init__(self, strategy: "CustomScriptStrategy"):
        self._strategy = strategy
        self.symbol = strategy.symbol
        self.config = dict(strategy.config)  # copy
        self.is_paper = strategy.is_paper
        self.tick_count = 0

    async def get_price(self) -> float:
        """Get the current mid price."""
        return await self._strategy.get_mid_price()

    async def get_last_price(self) -> float:
        """Get the last traded price."""
        return await self._strategy.get_last_price()

    async def buy(self, size: float, price: float | None = None):
        """Place a buy order. Market order if price is None."""
        return await self._strategy.buy(size, price)

    async def sell(self, size: float, price: float | None = None):
        """Place a sell order. Market order if price is None."""
        return await self._strategy.sell(size, price)

    async def cancel_all(self):
        """Cancel all open orders."""
        return await self._strategy.cancel_all()

    def log(self, message: str):
        """Log a message from the script."""
        logger.info(f"Script [{self._strategy.strategy_id}]: {message}")


class CustomScriptStrategy(BaseStrategy):
    """Executes a user-uploaded Python trading script."""

    def __init__(
        self,
        strategy_id: UUID,
        trading_client: DeltaTradingClient,
        symbol: str,
        config: dict,
        is_paper: bool = True,
        script_path: str = "",
    ):
        super().__init__(strategy_id, trading_client, symbol, config, is_paper)
        self.script_path = script_path
        self._user_instance = None
        self._context = ScriptContext(self)

    async def initialize(self):
        """Initialize exchange product info and load the user script."""
        await super().initialize()

        if not self.script_path:
            raise ValueError("No script path configured for custom_script strategy")

        path = Path(self.script_path)
        if not path.exists():
            raise ValueError(f"Script file not found: {self.script_path}")

        # Validate script before loading
        try:
            validate_script_file(self.script_path)
        except ScriptValidationError as e:
            raise ValueError(f"Script validation failed: {e}")

        # Load the user module
        spec = importlib.util.spec_from_file_location(
            f"user_strategy_{self.strategy_id}",
            self.script_path,
        )
        module = importlib.util.module_from_spec(spec)

        # Restrict the module's builtins
        safe_builtins = {
            k: v for k, v in __builtins__.items()
            if k not in {
                "exec", "eval", "compile", "__import__",
                "open", "input", "breakpoint", "exit", "quit",
            }
        } if isinstance(__builtins__, dict) else {
            k: getattr(__builtins__, k) for k in dir(__builtins__)
            if k not in {
                "exec", "eval", "compile", "__import__",
                "open", "input", "breakpoint", "exit", "quit",
            }
        }
        module.__builtins__ = safe_builtins

        spec.loader.exec_module(module)

        # Find the strategy class (class with on_tick method)
        user_cls = None
        for attr_name in dir(module):
            attr = getattr(module, attr_name)
            if (
                isinstance(attr, type)
                and attr_name != "ScriptContext"
                and hasattr(attr, "on_tick")
            ):
                user_cls = attr
                break

        if user_cls is None:
            raise ValueError("No strategy class with on_tick() found in script")

        # Instantiate with context
        self._user_instance = user_cls(self._context)
        logger.info(f"CustomScript {self.strategy_id}: loaded {user_cls.__name__} from {self.script_path}")

    async def on_tick(self):
        """Delegate to user script's on_tick."""
        self._context.tick_count = self.tick_count

        result = self._user_instance.on_tick()
        # Support both sync and async on_tick
        if hasattr(result, "__await__"):
            await result

    async def on_stop(self):
        """Call user script's on_stop if it exists."""
        if self._user_instance and hasattr(self._user_instance, "on_stop"):
            result = self._user_instance.on_stop()
            if hasattr(result, "__await__"):
                await result
        await super().on_stop()
