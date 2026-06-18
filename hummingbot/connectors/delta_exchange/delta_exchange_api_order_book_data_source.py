"""Delta Exchange order book data source.

Streams real-time orderbook updates and trade data via WebSocket.
Also provides REST-based snapshots and last traded prices.
"""

import asyncio
import json
import logging
import time
from typing import Any, Dict, List, Optional, Tuple

from hummingbot.connector.exchange.delta_exchange import delta_exchange_constants as CONSTANTS
from hummingbot.connector.exchange.delta_exchange import delta_exchange_web_utils as web_utils
from hummingbot.connector.exchange.delta_exchange.delta_exchange_utils import (
    delta_symbol_to_hb_pair,
    get_product_id_for_hb_pair,
    hb_pair_to_delta_symbol,
)
from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.core.web_assistant.ws_assistant import WSAssistant
from hummingbot.logger import HummingbotLogger

logger: Optional[HummingbotLogger] = None


class DeltaExchangeAPIOrderBookDataSource(OrderBookTrackerDataSource):
    _logger: Optional[HummingbotLogger] = None

    def __init__(
        self,
        trading_pairs: List[str],
        connector: "DeltaExchangeExchange",
        api_factory: WebAssistantsFactory,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
    ):
        super().__init__(trading_pairs)
        self._connector = connector
        self._api_factory = api_factory
        self._domain = domain
        self._trading_pairs = trading_pairs

    @classmethod
    def logger(cls) -> HummingbotLogger:
        if cls._logger is None:
            cls._logger = logging.getLogger(__name__)
        return cls._logger

    async def get_last_traded_prices(
        self, trading_pairs: List[str], domain: Optional[str] = None
    ) -> Dict[str, float]:
        """Fetch last traded prices from REST API."""
        result = {}
        for pair in trading_pairs:
            symbol = hb_pair_to_delta_symbol(pair)
            product_id = await self._resolve_product_id(pair)
            if product_id is None:
                continue
            try:
                resp = await web_utils.api_request(
                    path=f"{CONSTANTS.TICKER_PATH}/{product_id}",
                    api_factory=self._api_factory,
                    domain=domain or self._domain,
                    limit_id=CONSTANTS.TICKER_LIMIT_ID,
                )
                ticker = resp.get("result", {})
                price = float(ticker.get("close", ticker.get("mark_price", 0)))
                if price > 0:
                    result[pair] = price
            except Exception as e:
                self.logger().warning(f"Error fetching price for {pair}: {e}")
        return result

    async def _resolve_product_id(self, trading_pair: str) -> Optional[int]:
        """Look up the product ID via REST if not already cached."""
        from hummingbot.connector.exchange.delta_exchange.delta_exchange_utils import (
            register_symbol_mapping, hb_pair_to_delta_symbol,
        )
        product_id = get_product_id_for_hb_pair(trading_pair)
        if product_id is not None:
            return product_id
        # Fetch product list and seed the registry
        try:
            resp = await web_utils.api_request(
                path=CONSTANTS.PRODUCTS_PATH,
                api_factory=self._api_factory,
                domain=self._domain,
                limit_id=CONSTANTS.ORDERBOOK_LIMIT_ID,
            )
            for p in resp.get("result", []):
                sym = p.get("symbol", "")
                pid = p.get("id")
                if sym and pid:
                    from hummingbot.connector.exchange.delta_exchange.delta_exchange_utils import (
                        delta_symbol_to_hb_pair,
                    )
                    hb = delta_symbol_to_hb_pair(sym)
                    register_symbol_mapping(sym, hb, int(pid))
        except Exception as e:
            self.logger().warning(f"Could not fetch products to resolve {trading_pair}: {e}")
        return get_product_id_for_hb_pair(trading_pair)

    async def _request_order_book_snapshot(self, trading_pair: str) -> Dict[str, Any]:
        """Fetch a full L2 orderbook snapshot via REST."""
        product_id = await self._resolve_product_id(trading_pair)
        if product_id is None:
            raise ValueError(f"No product ID for {trading_pair}")

        resp = await web_utils.api_request(
            path=f"{CONSTANTS.ORDERBOOK_PATH}/{product_id}",
            api_factory=self._api_factory,
            domain=self._domain,
            limit_id=CONSTANTS.ORDERBOOK_LIMIT_ID,
        )
        data = resp.get("result", {})

        # Convert to Hummingbot orderbook format
        bids = []
        asks = []
        for entry in data.get("buy", []):
            bids.append([float(entry["price"]), float(entry["size"])])
        for entry in data.get("sell", []):
            asks.append([float(entry["price"]), float(entry["size"])])

        return {
            "trading_pair": trading_pair,
            "bids": bids,
            "asks": asks,
            "update_id": int(time.time() * 1000),
        }

    async def _order_book_snapshot(self, trading_pair: str) -> OrderBookMessage:
        """Get an orderbook snapshot as an OrderBookMessage."""
        snapshot = await self._request_order_book_snapshot(trading_pair)
        return OrderBookMessage(
            message_type=OrderBookMessageType.SNAPSHOT,
            content=snapshot,
            timestamp=time.time(),
        )

    async def subscribe_to_trading_pair(self, trading_pair: str, ws: WSAssistant) -> None:
        """Subscribe to orderbook and trade channels for a single trading pair."""
        symbol = hb_pair_to_delta_symbol(trading_pair)
        product_id = await self._resolve_product_id(trading_pair)
        if product_id is None:
            self.logger().warning(f"subscribe_to_trading_pair: no product_id for {trading_pair}")
            return
        await ws.send(WSJSONRequest(payload={
            "type": CONSTANTS.WS_TYPE_SUBSCRIBE,
            "payload": {
                "channels": [
                    {"name": CONSTANTS.WS_CHANNEL_ORDERBOOK, "symbols": [symbol]},
                    {"name": CONSTANTS.WS_CHANNEL_TRADES, "symbols": [symbol]},
                ]
            },
        }))
        self.logger().info(f"Subscribed to {trading_pair} ({symbol})")

    async def unsubscribe_from_trading_pair(self, trading_pair: str, ws: WSAssistant) -> None:
        """Unsubscribe from orderbook and trade channels for a single trading pair."""
        symbol = hb_pair_to_delta_symbol(trading_pair)
        await ws.send(WSJSONRequest(payload={
            "type": CONSTANTS.WS_TYPE_UNSUBSCRIBE,
            "payload": {
                "channels": [
                    {"name": CONSTANTS.WS_CHANNEL_ORDERBOOK, "symbols": [symbol]},
                    {"name": CONSTANTS.WS_CHANNEL_TRADES, "symbols": [symbol]},
                ]
            },
        }))
        self.logger().info(f"Unsubscribed from {trading_pair} ({symbol})")

    async def _connected_websocket_assistant(self) -> WSAssistant:
        """Create and connect a WebSocket assistant."""
        ws_url = web_utils.wss_url(self._domain)
        ws: WSAssistant = await self._api_factory.get_ws_assistant()
        await ws.connect(ws_url=ws_url, ping_timeout=CONSTANTS.WS_HEARTBEAT_INTERVAL)
        return ws

    async def _subscribe_channels(self, ws: WSAssistant):
        """Subscribe to orderbook and trade channels for all trading pairs."""
        for pair in self._trading_pairs:
            symbol = hb_pair_to_delta_symbol(pair)
            # Resolve product ID on demand — fetches /v2/products if registry is empty
            product_id = await self._resolve_product_id(pair)
            if product_id is None:
                self.logger().warning(f"Skipping WS subscription for {pair}: no product_id")
                continue

            # Subscribe to L2 orderbook
            subscribe_ob = WSJSONRequest(
                payload={
                    "type": CONSTANTS.WS_TYPE_SUBSCRIBE,
                    "payload": {
                        "channels": [
                            {"name": CONSTANTS.WS_CHANNEL_ORDERBOOK, "symbols": [symbol]}
                        ]
                    },
                }
            )
            await ws.send(subscribe_ob)

            # Subscribe to recent trades
            subscribe_trades = WSJSONRequest(
                payload={
                    "type": CONSTANTS.WS_TYPE_SUBSCRIBE,
                    "payload": {
                        "channels": [
                            {"name": CONSTANTS.WS_CHANNEL_TRADES, "symbols": [symbol]}
                        ]
                    },
                }
            )
            await ws.send(subscribe_trades)

            self.logger().info(f"Subscribed to orderbook and trades for {symbol}")

    def _channel_originating_message(self, event_message: Dict[str, Any]) -> str:
        """Determine which queue an incoming WS message should go to."""
        channel = event_message.get("type", "")

        if channel == CONSTANTS.WS_CHANNEL_ORDERBOOK:
            return self._diff_messages_queue_key
        elif channel == CONSTANTS.WS_CHANNEL_TRADES:
            return self._trade_messages_queue_key

        return ""

    async def _parse_order_book_diff_message(
        self, raw_message: Dict[str, Any], message_queue: asyncio.Queue
    ):
        """Parse an orderbook diff/update message from WebSocket."""
        data = raw_message.get("data", raw_message)
        symbol = raw_message.get("symbol", data.get("symbol", ""))
        trading_pair = delta_symbol_to_hb_pair(symbol)

        bids = []
        asks = []
        for entry in data.get("buy", []):
            bids.append([float(entry.get("price", 0)), float(entry.get("size", 0))])
        for entry in data.get("sell", []):
            asks.append([float(entry.get("price", 0)), float(entry.get("size", 0))])

        msg = OrderBookMessage(
            message_type=OrderBookMessageType.DIFF,
            content={
                "trading_pair": trading_pair,
                "bids": bids,
                "asks": asks,
                "update_id": int(time.time() * 1000),
            },
            timestamp=time.time(),
        )
        message_queue.put_nowait(msg)

    async def _parse_trade_message(
        self, raw_message: Dict[str, Any], message_queue: asyncio.Queue
    ):
        """Parse a trade message from WebSocket."""
        data = raw_message.get("data", raw_message)
        symbol = raw_message.get("symbol", data.get("symbol", ""))
        trading_pair = delta_symbol_to_hb_pair(symbol)

        # Delta Exchange sends trades as a list or single object
        trades = data if isinstance(data, list) else [data]

        for trade in trades:
            msg = OrderBookMessage(
                message_type=OrderBookMessageType.TRADE,
                content={
                    "trading_pair": trading_pair,
                    "trade_type": "buy" if trade.get("buyer_role") == "taker" else "sell",
                    "trade_id": str(trade.get("id", int(time.time() * 1000))),
                    "price": str(trade.get("price", 0)),
                    "amount": str(trade.get("size", 0)),
                    "update_id": int(time.time() * 1000),
                },
                timestamp=float(trade.get("timestamp", time.time())),
            )
            message_queue.put_nowait(msg)

    async def listen_for_order_book_diffs(self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue):
        """Listen for real-time orderbook diff messages."""
        while True:
            try:
                ws = await self._connected_websocket_assistant()
                await self._subscribe_channels(ws)

                async for raw_msg in ws.iter_messages():
                    msg = raw_msg.data if hasattr(raw_msg, "data") else raw_msg
                    if isinstance(msg, str):
                        msg = json.loads(msg)

                    msg_type = msg.get("type", "")
                    if msg_type == CONSTANTS.WS_CHANNEL_ORDERBOOK:
                        await self._parse_order_book_diff_message(msg, output)

            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.logger().warning(f"Orderbook WS error: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)

    async def listen_for_trades(self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue):
        """Listen for real-time trade messages."""
        while True:
            try:
                ws = await self._connected_websocket_assistant()
                await self._subscribe_channels(ws)

                async for raw_msg in ws.iter_messages():
                    msg = raw_msg.data if hasattr(raw_msg, "data") else raw_msg
                    if isinstance(msg, str):
                        msg = json.loads(msg)

                    msg_type = msg.get("type", "")
                    if msg_type == CONSTANTS.WS_CHANNEL_TRADES:
                        await self._parse_trade_message(msg, output)

            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.logger().warning(f"Trades WS error: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)

    async def listen_for_order_book_snapshots(self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue):
        """Periodically fetch full orderbook snapshots."""
        while True:
            try:
                for pair in self._trading_pairs:
                    snapshot_msg = await self._order_book_snapshot(pair)
                    output.put_nowait(snapshot_msg)
                await asyncio.sleep(60)  # Refresh snapshot every 60 seconds
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.logger().warning(f"Snapshot error: {e}. Retrying in 10s...")
                await asyncio.sleep(10)
