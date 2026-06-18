"""Delta Exchange user stream data source.

Handles authenticated WebSocket connection for real-time:
- Order status updates (created, filled, cancelled)
- Fill/trade notifications
- Balance/margin changes
"""

import asyncio
import json
import logging
import time
from typing import Any, Dict, List, Optional

from hummingbot.connector.exchange.delta_exchange import delta_exchange_constants as CONSTANTS
from hummingbot.connector.exchange.delta_exchange import delta_exchange_web_utils as web_utils
from hummingbot.connector.exchange.delta_exchange.delta_exchange_auth import DeltaExchangeAuth
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.core.web_assistant.ws_assistant import WSAssistant
from hummingbot.logger import HummingbotLogger


class DeltaExchangeAPIUserStreamDataSource(UserStreamTrackerDataSource):
    _logger: Optional[HummingbotLogger] = None

    # Event type constants for the message queue
    ORDER_EVENT_TYPE = "order"
    FILL_EVENT_TYPE = "fill"
    BALANCE_EVENT_TYPE = "balance"

    def __init__(
        self,
        auth: DeltaExchangeAuth,
        trading_pairs: List[str],
        connector: "DeltaExchangeExchange",
        api_factory: WebAssistantsFactory,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
    ):
        super().__init__()
        self._auth = auth
        self._trading_pairs = trading_pairs
        self._connector = connector
        self._api_factory = api_factory
        self._domain = domain
        self._last_recv_time: float = 0

    @classmethod
    def logger(cls) -> HummingbotLogger:
        if cls._logger is None:
            cls._logger = logging.getLogger(__name__)
        return cls._logger

    @property
    def last_recv_time(self) -> float:
        return self._last_recv_time

    async def _connected_websocket_assistant(self) -> WSAssistant:
        """Create an authenticated WebSocket connection."""
        ws_url = web_utils.wss_url(self._domain)
        ws: WSAssistant = await self._api_factory.get_ws_assistant()
        await ws.connect(ws_url=ws_url, ping_timeout=CONSTANTS.WS_HEARTBEAT_INTERVAL)

        # Send authentication message
        auth_payload = self._auth.get_ws_auth_payload()
        auth_request = WSJSONRequest(payload=auth_payload)
        await ws.send(auth_request)

        # Wait for auth response
        auth_response = await ws.receive()
        if hasattr(auth_response, "data"):
            resp_data = auth_response.data
            if isinstance(resp_data, str):
                resp_data = json.loads(resp_data)
            if resp_data.get("type") == "error":
                raise ValueError(f"WebSocket auth failed: {resp_data}")

        self.logger().info("Delta Exchange user stream WebSocket authenticated")
        return ws

    async def _subscribe_channels(self, ws: WSAssistant):
        """Subscribe to private channels for order and balance updates."""
        # Subscribe to order updates
        subscribe_orders = WSJSONRequest(
            payload={
                "type": CONSTANTS.WS_TYPE_SUBSCRIBE,
                "payload": {
                    "channels": [
                        {"name": CONSTANTS.WS_CHANNEL_USER_ORDERS},
                    ]
                },
            }
        )
        await ws.send(subscribe_orders)

        # Subscribe to fill/trade updates
        subscribe_fills = WSJSONRequest(
            payload={
                "type": CONSTANTS.WS_TYPE_SUBSCRIBE,
                "payload": {
                    "channels": [
                        {"name": CONSTANTS.WS_CHANNEL_USER_FILLS},
                    ]
                },
            }
        )
        await ws.send(subscribe_fills)

        # Subscribe to margin/balance updates
        subscribe_margins = WSJSONRequest(
            payload={
                "type": CONSTANTS.WS_TYPE_SUBSCRIBE,
                "payload": {
                    "channels": [
                        {"name": CONSTANTS.WS_CHANNEL_USER_MARGINS},
                    ]
                },
            }
        )
        await ws.send(subscribe_margins)

        # Subscribe to position updates
        subscribe_positions = WSJSONRequest(
            payload={
                "type": CONSTANTS.WS_TYPE_SUBSCRIBE,
                "payload": {
                    "channels": [
                        {"name": CONSTANTS.WS_CHANNEL_USER_POSITIONS},
                    ]
                },
            }
        )
        await ws.send(subscribe_positions)

        self.logger().info("Subscribed to Delta Exchange private channels")

    async def _process_websocket_messages(self, websocket_assistant: WSAssistant, queue: asyncio.Queue):
        """Process incoming WebSocket messages and heartbeat."""
        async for raw_msg in websocket_assistant.iter_messages():
            self._last_recv_time = time.time()

            msg = raw_msg.data if hasattr(raw_msg, "data") else raw_msg
            if isinstance(msg, str):
                try:
                    msg = json.loads(msg)
                except json.JSONDecodeError:
                    continue

            await self._process_event_message(msg, queue)

    async def _process_event_message(self, event_message: Dict[str, Any], queue: asyncio.Queue):
        """Route WebSocket messages to the output queue with proper event types."""
        msg_type = event_message.get("type", "")

        if msg_type == CONSTANTS.WS_CHANNEL_USER_ORDERS:
            # Order update event
            event_message["event_type"] = self.ORDER_EVENT_TYPE
            queue.put_nowait(event_message)

        elif msg_type == CONSTANTS.WS_CHANNEL_USER_FILLS:
            # Fill/trade event
            event_message["event_type"] = self.FILL_EVENT_TYPE
            queue.put_nowait(event_message)

        elif msg_type in (CONSTANTS.WS_CHANNEL_USER_MARGINS, CONSTANTS.WS_CHANNEL_USER_POSITIONS):
            # Balance/margin event
            event_message["event_type"] = self.BALANCE_EVENT_TYPE
            queue.put_nowait(event_message)

        elif msg_type == "subscriptions":
            # Subscription confirmation, ignore
            self.logger().debug(f"Subscription confirmed: {event_message}")

        elif msg_type == "error":
            self.logger().error(f"User stream error: {event_message}")

        # Ignore heartbeat/pong messages

    async def listen_for_user_stream(self, output: asyncio.Queue):
        """Main loop: connect, authenticate, subscribe, and stream events."""
        while True:
            try:
                ws = await self._connected_websocket_assistant()
                await self._subscribe_channels(ws)
                await self._process_websocket_messages(ws, output)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.logger().warning(
                    f"User stream connection error: {e}. Reconnecting in 5s..."
                )
                await asyncio.sleep(5)
