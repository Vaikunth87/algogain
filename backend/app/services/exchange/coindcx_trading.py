"""CoinDCX trading client for order placement and paper trading simulation.

CoinDCX has no testnet, so paper trading is simulated:
- Real market data is fetched for prices
- Orders are tracked locally (not sent to the exchange)
- Positions and PnL are calculated in-memory

For live trading, orders are placed via the CoinDCX API.
"""

import hashlib
import hmac
import json
import logging
import time
from uuid import uuid4

import httpx

from app.config import get_settings

settings = get_settings()
logger = logging.getLogger(__name__)


class CoinDCXTradingClient:
    """Trading client for CoinDCX with paper trading support."""

    def __init__(self, api_key: str, api_secret: str, paper: bool = True):
        self.api_key = api_key
        self.api_secret = api_secret
        self.base_url = settings.COINDCX_BASE_URL
        self.paper = paper

        # Paper trading state
        self._paper_orders: list[dict] = []
        self._paper_position: float = 0.0
        self._paper_cash: float = 100000.0  # Virtual cash

    def _sign(self, body: str) -> str:
        return hmac.new(
            self.api_secret.encode("utf-8"),
            body.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _auth_headers(self, body: str) -> dict:
        return {
            "X-AUTH-APIKEY": self.api_key,
            "X-AUTH-SIGNATURE": self._sign(body),
            "Content-Type": "application/json",
            "User-Agent": "Algogain/0.1",
        }

    async def get_ticker(self, pair: str) -> dict:
        """Get current ticker for a pair."""
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}/exchange/ticker",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            for item in resp.json():
                if item.get("market") == pair:
                    return item
        return {}

    async def get_orderbook(self, pair: str) -> dict:
        """Get orderbook for a pair."""
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}/market_data/orderbook",
                params={"pair": pair},
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            return resp.json()

    async def get_product(self, symbol: str) -> dict | None:
        """Get market details for a symbol.
        Returns dict with 'id' (using symbol as id for CoinDCX).
        """
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}/exchange/v1/markets_details",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            for market in resp.json():
                if market.get("symbol") == symbol or market.get("pair") == symbol:
                    return {
                        "id": market.get("pair", symbol),
                        "symbol": market.get("symbol", symbol),
                        "pair": market.get("pair", symbol),
                        "tick_size": float(market.get("step", "0.01")),
                        "min_quantity": float(market.get("min_quantity", "0.001")),
                        "max_quantity": float(market.get("max_quantity", "100000")),
                    }
        return None

    async def get_balances(self) -> dict:
        """Get account balances."""
        if self.paper:
            return {
                "USDT": {"balance": str(self._paper_cash), "available_balance": str(self._paper_cash)},
                "POSITION": {"balance": str(self._paper_position), "available_balance": str(self._paper_position)},
            }

        timestamp = int(time.time() * 1000)
        body = json.dumps({"timestamp": timestamp}, separators=(",", ":"))
        headers = self._auth_headers(body)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"{self.base_url}/exchange/v1/users/balances",
                headers=headers,
                content=body,
            )
            resp.raise_for_status()
            data = resp.json()

        balances = {}
        for item in data:
            currency = item.get("currency", "unknown")
            balance = float(item.get("balance", 0))
            if balance > 0:
                balances[currency] = {
                    "balance": str(balance),
                    "available_balance": str(balance - float(item.get("locked_balance", 0))),
                }
        return balances

    async def place_order(
        self,
        product_id: str,  # CoinDCX uses pair string as product_id
        side: str,
        size: float,
        order_type: str = "market_order",
        limit_price: float | None = None,
    ) -> dict:
        """Place an order. Paper mode simulates fills locally."""
        if self.paper:
            return await self._paper_order(product_id, side, size, order_type, limit_price)

        # Live order
        timestamp = int(time.time() * 1000)
        body_dict = {
            "side": "buy" if side == "buy" else "sell",
            "order_type": "market_order" if order_type == "market_order" else "limit_order",
            "market": product_id,
            "total_quantity": size,
            "timestamp": timestamp,
        }
        if order_type == "limit_order" and limit_price is not None:
            body_dict["price_per_unit"] = limit_price

        body = json.dumps(body_dict, separators=(",", ":"))
        headers = self._auth_headers(body)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"{self.base_url}/exchange/v1/orders/create",
                headers=headers,
                content=body,
            )
            resp.raise_for_status()
            result = resp.json()
            logger.info(f"CoinDCX order placed: {side} {size} {product_id}, id={result.get('id')}")
            return {
                "id": result.get("id", ""),
                "side": side,
                "size": size,
                "average_fill_price": result.get("avg_price", limit_price or 0),
                "status": result.get("status", "open"),
            }

    async def _paper_order(
        self, pair: str, side: str, size: float, order_type: str, limit_price: float | None
    ) -> dict:
        """Simulate an order fill against real market data."""
        ticker = await self.get_ticker(pair)
        fill_price = float(ticker.get("last_price", limit_price or 0))

        if fill_price <= 0:
            raise ValueError(f"Cannot get price for {pair}")

        order_id = str(uuid4())[:8]
        cost = fill_price * size

        if side == "buy":
            if cost > self._paper_cash:
                raise ValueError(f"Insufficient paper funds: need {cost:.2f}, have {self._paper_cash:.2f}")
            self._paper_cash -= cost
            self._paper_position += size
        else:
            if size > self._paper_position:
                raise ValueError(f"Insufficient paper position: need {size}, have {self._paper_position}")
            self._paper_cash += cost
            self._paper_position -= size

        order = {
            "id": order_id,
            "side": side,
            "size": size,
            "average_fill_price": fill_price,
            "status": "filled",
            "paper": True,
        }
        self._paper_orders.append(order)
        logger.info(f"CoinDCX paper order: {side} {size} @ {fill_price:.2f} (cash={self._paper_cash:.2f})")
        return order

    async def cancel_order(self, product_id: str, order_id: str) -> dict:
        """Cancel an open order."""
        if self.paper:
            return {"id": order_id, "status": "cancelled"}

        timestamp = int(time.time() * 1000)
        body_dict = {"id": order_id, "timestamp": timestamp}
        body = json.dumps(body_dict, separators=(",", ":"))
        headers = self._auth_headers(body)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"{self.base_url}/exchange/v1/orders/cancel",
                headers=headers,
                content=body,
            )
            resp.raise_for_status()
            return resp.json()

    async def cancel_all_orders(self, product_id: str) -> dict:
        """Cancel all open orders for a market."""
        if self.paper:
            return {"status": "cancelled"}

        timestamp = int(time.time() * 1000)
        body_dict = {"market": product_id, "timestamp": timestamp}
        body = json.dumps(body_dict, separators=(",", ":"))
        headers = self._auth_headers(body)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"{self.base_url}/exchange/v1/orders/cancel_all",
                headers=headers,
                content=body,
            )
            resp.raise_for_status()
            return resp.json()

    async def get_open_orders(self, product_id: str | None = None) -> list[dict]:
        """Get open orders."""
        if self.paper:
            return []

        timestamp = int(time.time() * 1000)
        body_dict = {"timestamp": timestamp}
        if product_id:
            body_dict["market"] = product_id
        body = json.dumps(body_dict, separators=(",", ":"))
        headers = self._auth_headers(body)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"{self.base_url}/exchange/v1/orders/active_orders",
                headers=headers,
                content=body,
            )
            resp.raise_for_status()
            return resp.json().get("orders", [])
