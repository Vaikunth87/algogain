"""Delta Exchange main connector implementing ExchangePyBase.

Handles:
- Order lifecycle (place, cancel, track status)
- Balance management
- Trading rules (min order size, tick size, etc.)
- Real-time event processing from WebSocket user stream
- Fee calculation
"""

import asyncio
import json
import logging
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from hummingbot.connector.exchange.delta_exchange import delta_exchange_constants as CONSTANTS
from hummingbot.connector.exchange.delta_exchange import delta_exchange_web_utils as web_utils
from hummingbot.connector.exchange.delta_exchange.delta_exchange_api_order_book_data_source import (
    DeltaExchangeAPIOrderBookDataSource,
)
from hummingbot.connector.exchange.delta_exchange.delta_exchange_api_user_stream_data_source import (
    DeltaExchangeAPIUserStreamDataSource,
)
from hummingbot.connector.exchange.delta_exchange.delta_exchange_auth import DeltaExchangeAuth
from hummingbot.connector.exchange.delta_exchange.delta_exchange_utils import (
    delta_symbol_to_hb_pair,
    get_product_id_for_hb_pair,
    hb_pair_to_delta_symbol,
    register_symbol_mapping,
)
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.connector.utils import combine_to_hb_trading_pair
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate, TradeUpdate
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.trade_fee import TokenAmount, TradeFeeBase, TradeFeeSchema, DeductedFromReturnsTradeFee
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.logger import HummingbotLogger

logger: Optional[HummingbotLogger] = None


class DeltaExchangeExchange(ExchangePyBase):
    """Hummingbot connector for Delta Exchange (India).

    Supports perpetual futures trading on Delta Exchange
    with both testnet and mainnet.
    """

    _logger: Optional[HummingbotLogger] = None

    # Fee schema: maker/taker fees deducted from returns
    DEFAULT_FEES = TradeFeeSchema(
        maker_percent_fee_decimal=Decimal("0.0005"),  # 0.05%
        taker_percent_fee_decimal=Decimal("0.0005"),  # 0.05%
        buy_percent_fee_deducted_from_returns=True,
    )

    def __init__(
        self,
        client_config_map: "ClientConfigAdapter",
        delta_exchange_api_key: str,
        delta_exchange_api_secret: str,
        trading_pairs: Optional[List[str]] = None,
        trading_required: bool = True,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
    ):
        self._delta_exchange_api_key = delta_exchange_api_key
        self._delta_exchange_api_secret = delta_exchange_api_secret
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs or []
        # Product ID cache: symbol -> product_id
        self._product_id_map: Dict[str, int] = {}
        super().__init__(client_config_map)

    @classmethod
    def logger(cls) -> HummingbotLogger:
        if cls._logger is None:
            cls._logger = logging.getLogger(__name__)
        return cls._logger

    # ── Properties required by ExchangePyBase ──────────────────────────

    @property
    def name(self) -> str:
        return "delta_exchange"

    @property
    def authenticator(self) -> DeltaExchangeAuth:
        return DeltaExchangeAuth(
            api_key=self._delta_exchange_api_key,
            api_secret=self._delta_exchange_api_secret,
        )

    @property
    def rate_limits_rules(self):
        return CONSTANTS.RATE_LIMITS

    @property
    def domain(self) -> str:
        return self._domain

    @property
    def client_order_id_max_length(self) -> int:
        return 36  # UUID length

    @property
    def client_order_id_prefix(self) -> str:
        return "AG"  # Algogain prefix

    @property
    def trading_rules_request_path(self) -> str:
        return CONSTANTS.PRODUCTS_PATH

    @property
    def trading_pairs_request_path(self) -> str:
        return CONSTANTS.PRODUCTS_PATH

    @property
    def check_network_request_path(self) -> str:
        return CONSTANTS.SERVER_TIME_PATH

    @property
    def trading_pairs(self) -> List[str]:
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        return True

    @property
    def is_trading_required(self) -> bool:
        return self._trading_required

    def supported_order_types(self) -> List[OrderType]:
        return [OrderType.LIMIT, OrderType.MARKET]

    # ── Factory methods ────────────────────────────────────────────────

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        return web_utils.build_api_factory(
            throttler=self._throttler,
            auth=self.authenticator,
        )

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        return DeltaExchangeAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
        )

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        return DeltaExchangeAPIUserStreamDataSource(
            auth=self.authenticator,
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
        )

    # ── Trading pair initialization ────────────────────────────────────

    async def _initialize_trading_pair_symbols_from_exchange_info(
        self, exchange_info: Dict[str, Any]
    ):
        """Build symbol mapping from exchange product list."""
        products = exchange_info.get("result", [])
        for product in products:
            symbol = product.get("symbol", "")
            product_id = product.get("id")
            if not symbol or not product_id:
                continue

            # Convert to Hummingbot pair format
            hb_pair = delta_symbol_to_hb_pair(symbol)
            register_symbol_mapping(symbol, hb_pair, product_id)
            self._product_id_map[symbol] = product_id

    # ── Trading rules ──────────────────────────────────────────────────

    async def _format_trading_rules(
        self, exchange_info_dict: Dict[str, Any]
    ) -> List[TradingRule]:
        """Parse exchange products into TradingRule objects."""
        rules = []
        products = exchange_info_dict.get("result", [])

        for product in products:
            symbol = product.get("symbol", "")
            if not symbol:
                continue

            hb_pair = delta_symbol_to_hb_pair(symbol)
            try:
                tick_size = Decimal(str(product.get("tick_size", "0.5")))
                contract_value = Decimal(str(product.get("contract_value", "0.001")))
                min_size = Decimal(str(product.get("min_size", "1")))

                rules.append(
                    TradingRule(
                        trading_pair=hb_pair,
                        min_order_size=min_size * contract_value,
                        max_order_size=Decimal("1000000"),
                        min_price_increment=tick_size,
                        min_base_amount_increment=contract_value,
                        min_notional_size=Decimal("0"),
                    )
                )
            except Exception as e:
                self.logger().warning(f"Error parsing trading rule for {symbol}: {e}")

        return rules

    # ── Order placement ────────────────────────────────────────────────

    async def _place_order(
        self,
        order_id: str,
        trading_pair: str,
        amount: Decimal,
        trade_type: TradeType,
        order_type: OrderType,
        price: Decimal,
        **kwargs,
    ) -> Tuple[str, float]:
        """Place an order on Delta Exchange.

        Returns (exchange_order_id, timestamp).
        """
        symbol = hb_pair_to_delta_symbol(trading_pair)
        product_id = self._product_id_map.get(symbol) or get_product_id_for_hb_pair(trading_pair)

        if product_id is None:
            raise ValueError(f"Product ID not found for {trading_pair}")

        side = CONSTANTS.SIDE_BUY if trade_type == TradeType.BUY else CONSTANTS.SIDE_SELL

        if order_type == OrderType.MARKET:
            delta_order_type = CONSTANTS.ORDER_TYPE_MARKET
        else:
            delta_order_type = CONSTANTS.ORDER_TYPE_LIMIT

        body = {
            "product_id": product_id,
            "side": side,
            "size": int(amount),  # Delta Exchange uses integer contract sizes
            "order_type": delta_order_type,
        }

        if delta_order_type == CONSTANTS.ORDER_TYPE_LIMIT:
            body["limit_price"] = str(price)

        # Add client order ID if supported
        body["client_id"] = order_id

        body_str = json.dumps(body)
        resp = await web_utils.api_request(
            path=CONSTANTS.ORDERS_PATH,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
            method=RESTMethod.POST,
            data=body_str,
            is_auth_required=True,
            limit_id=CONSTANTS.PLACE_ORDER_LIMIT_ID,
        )

        result = resp.get("result", {})
        exchange_order_id = str(result.get("id", ""))
        timestamp = float(result.get("created_at", time.time()))

        self.logger().info(
            f"Order placed: {side} {amount} {trading_pair} @ {price}, "
            f"exchange_id={exchange_order_id}"
        )

        return exchange_order_id, timestamp

    # ── Order cancellation ─────────────────────────────────────────────

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder) -> bool:
        """Cancel an order on Delta Exchange."""
        symbol = hb_pair_to_delta_symbol(tracked_order.trading_pair)
        product_id = self._product_id_map.get(symbol) or get_product_id_for_hb_pair(
            tracked_order.trading_pair
        )

        if product_id is None:
            self.logger().warning(f"Cannot cancel: product ID not found for {tracked_order.trading_pair}")
            return False

        exchange_order_id = tracked_order.exchange_order_id
        if not exchange_order_id:
            self.logger().warning(f"Cannot cancel order {order_id}: no exchange order ID")
            return False

        body = {
            "id": int(exchange_order_id),
            "product_id": product_id,
        }
        body_str = json.dumps(body)

        try:
            await web_utils.api_request(
                path=CONSTANTS.ORDERS_PATH,
                api_factory=self._web_assistants_factory,
                domain=self._domain,
                method=RESTMethod.DELETE,
                data=body_str,
                is_auth_required=True,
                limit_id=CONSTANTS.CANCEL_ORDER_LIMIT_ID,
            )
            self.logger().info(f"Order cancelled: {exchange_order_id}")
            return True
        except Exception as e:
            self.logger().error(f"Cancel order failed for {exchange_order_id}: {e}")
            return False

    # ── Balance updates ────────────────────────────────────────────────

    async def _update_balances(self):
        """Fetch and update account balances."""
        resp = await web_utils.api_request(
            path=CONSTANTS.BALANCES_PATH,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
            is_auth_required=True,
            limit_id=CONSTANTS.BALANCES_LIMIT_ID,
        )

        balances = resp.get("result", [])
        self._account_available_balances.clear()
        self._account_balances.clear()

        for item in balances:
            asset = item.get("asset_symbol", item.get("asset_id", ""))
            if not asset:
                continue
            total = Decimal(str(item.get("balance", "0")))
            available = Decimal(str(item.get("available_balance", str(total))))

            if total > 0 or available > 0:
                self._account_balances[asset] = total
                self._account_available_balances[asset] = available

    # ── Order status tracking ──────────────────────────────────────────

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        """Query the status of a single order from the REST API."""
        exchange_order_id = tracked_order.exchange_order_id

        resp = await web_utils.api_request(
            path=f"{CONSTANTS.ORDERS_PATH}/{exchange_order_id}",
            api_factory=self._web_assistants_factory,
            domain=self._domain,
            is_auth_required=True,
            limit_id=CONSTANTS.ORDERS_LIMIT_ID,
        )

        order_data = resp.get("result", {})
        return self._parse_order_update(order_data, tracked_order)

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        """Fetch all fills for an order."""
        exchange_order_id = order.exchange_order_id
        if not exchange_order_id:
            return []

        try:
            resp = await web_utils.api_request(
                path=CONSTANTS.FILLS_PATH,
                api_factory=self._web_assistants_factory,
                domain=self._domain,
                params={"order_id": exchange_order_id},
                is_auth_required=True,
                limit_id=CONSTANTS.FILLS_LIMIT_ID,
            )

            fills = resp.get("result", [])
            trade_updates = []

            for fill in fills:
                fee = TradeFeeBase.new_spot_fee(
                    fee_schema=self.DEFAULT_FEES,
                    trade_type=TradeType.BUY if fill.get("side") == "buy" else TradeType.SELL,
                    percent_token=fill.get("commission_currency", "USD"),
                    flat_fees=[TokenAmount(
                        fill.get("commission_currency", "USD"),
                        Decimal(str(fill.get("commission", "0"))),
                    )],
                )

                trade_updates.append(
                    TradeUpdate(
                        trade_id=str(fill.get("id", "")),
                        client_order_id=order.client_order_id,
                        exchange_order_id=exchange_order_id,
                        trading_pair=order.trading_pair,
                        fee=fee,
                        fill_base_amount=Decimal(str(fill.get("size", "0"))),
                        fill_quote_amount=Decimal(str(fill.get("size", "0"))) * Decimal(str(fill.get("fill_price", "0"))),
                        fill_price=Decimal(str(fill.get("fill_price", "0"))),
                        fill_timestamp=float(fill.get("created_at", time.time())),
                    )
                )

            return trade_updates
        except Exception as e:
            self.logger().warning(f"Error fetching fills for order {exchange_order_id}: {e}")
            return []

    # ── Fee calculation ────────────────────────────────────────────────

    def _get_fee(
        self,
        base_currency: str,
        quote_currency: str,
        order_type: OrderType,
        order_side: TradeType,
        amount: Decimal,
        price: Decimal = Decimal("0"),
        is_maker: Optional[bool] = None,
    ) -> TradeFeeBase:
        """Calculate trading fee."""
        is_maker = is_maker or (order_type is OrderType.LIMIT)
        return DeductedFromReturnsTradeFee(
            percent=self.DEFAULT_FEES.maker_percent_fee_decimal
            if is_maker
            else self.DEFAULT_FEES.taker_percent_fee_decimal
        )

    async def _update_trading_fees(self):
        """Fees are static for now. Could fetch from API in future."""
        pass

    # ── User stream event processing ───────────────────────────────────

    async def _user_stream_event_listener(self):
        """Process events from the user stream WebSocket."""
        async for event in self._iter_user_event_queue():
            try:
                event_type = event.get("event_type", "")
                data = event.get("data", event)

                if event_type == DeltaExchangeAPIUserStreamDataSource.ORDER_EVENT_TYPE:
                    await self._process_order_event(data)
                elif event_type == DeltaExchangeAPIUserStreamDataSource.FILL_EVENT_TYPE:
                    await self._process_fill_event(data)
                elif event_type == DeltaExchangeAPIUserStreamDataSource.BALANCE_EVENT_TYPE:
                    await self._update_balances()

            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.logger().error(f"Error processing user stream event: {e}")

    async def _process_order_event(self, data: Dict[str, Any]):
        """Process an order update from the WebSocket."""
        if isinstance(data, list):
            for order_data in data:
                await self._handle_single_order_event(order_data)
        else:
            await self._handle_single_order_event(data)

    async def _handle_single_order_event(self, order_data: Dict[str, Any]):
        """Handle a single order event."""
        exchange_order_id = str(order_data.get("id", ""))
        client_order_id = order_data.get("client_id", "")

        # Find the tracked order
        tracked_order = None
        for o in self.in_flight_orders.values():
            if o.exchange_order_id == exchange_order_id or o.client_order_id == client_order_id:
                tracked_order = o
                break

        if tracked_order is None:
            return

        order_update = self._parse_order_update(order_data, tracked_order)
        self._order_tracker.process_order_update(order_update)

    def _parse_order_update(self, order_data: Dict[str, Any], tracked_order: InFlightOrder) -> OrderUpdate:
        """Parse Delta Exchange order data into an OrderUpdate."""
        status = order_data.get("state", order_data.get("status", ""))
        hb_status = CONSTANTS.DELTA_TO_HB_STATUS.get(status, "OPEN")

        new_state = OrderState[hb_status] if hb_status in OrderState.__members__ else OrderState.OPEN

        # Check if fully filled
        size = Decimal(str(order_data.get("size", "0")))
        filled = Decimal(str(order_data.get("filled_quantity", order_data.get("unfilled_size", size))))
        if status == "closed" or (size > 0 and filled >= size):
            new_state = OrderState.FILLED

        return OrderUpdate(
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=str(order_data.get("id", tracked_order.exchange_order_id)),
            trading_pair=tracked_order.trading_pair,
            update_timestamp=float(order_data.get("updated_at", time.time())),
            new_state=new_state,
        )

    async def _process_fill_event(self, data: Dict[str, Any]):
        """Process a fill/trade event from the WebSocket."""
        fills = data if isinstance(data, list) else [data]

        for fill in fills:
            exchange_order_id = str(fill.get("order_id", ""))

            # Find tracked order
            tracked_order = None
            for o in self.in_flight_orders.values():
                if o.exchange_order_id == exchange_order_id:
                    tracked_order = o
                    break

            if tracked_order is None:
                continue

            trade_type = TradeType.BUY if fill.get("side") == "buy" else TradeType.SELL
            fee = TradeFeeBase.new_spot_fee(
                fee_schema=self.DEFAULT_FEES,
                trade_type=trade_type,
                percent_token=fill.get("commission_currency", "USD"),
                flat_fees=[TokenAmount(
                    fill.get("commission_currency", "USD"),
                    Decimal(str(fill.get("commission", "0"))),
                )],
            )

            trade_update = TradeUpdate(
                trade_id=str(fill.get("id", "")),
                client_order_id=tracked_order.client_order_id,
                exchange_order_id=exchange_order_id,
                trading_pair=tracked_order.trading_pair,
                fee=fee,
                fill_base_amount=Decimal(str(fill.get("size", "0"))),
                fill_quote_amount=Decimal(str(fill.get("size", "0"))) * Decimal(str(fill.get("fill_price", "0"))),
                fill_price=Decimal(str(fill.get("fill_price", "0"))),
                fill_timestamp=float(fill.get("created_at", time.time())),
            )

            self._order_tracker.process_trade_update(trade_update)

    # ── Error detection helpers ────────────────────────────────────────

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception) -> bool:
        error_str = str(request_exception).lower()
        return "timestamp" in error_str or "time" in error_str

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        return "not found" in str(status_update_exception).lower()

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        return "not found" in str(cancelation_exception).lower()
