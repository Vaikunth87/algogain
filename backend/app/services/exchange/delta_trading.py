"""Delta Exchange trading client - handles order placement, cancellation, and position queries."""

import hashlib
import hmac
import json
import logging
import time

import httpx

from app.config import get_settings

settings = get_settings()
logger = logging.getLogger(__name__)


class DeltaTradingClient:
    """Authenticated client for Delta Exchange trading operations."""

    def __init__(self, api_key: str, api_secret: str, testnet: bool = True):
        self.api_key = api_key
        self.api_secret = api_secret
        if testnet:
            self.base_url = settings.DELTA_EXCHANGE_TESTNET_URL
        else:
            self.base_url = settings.DELTA_EXCHANGE_BASE_URL

    def _sign(self, method: str, path: str, timestamp: str, query_string: str = "", body: str = "") -> str:
        message = method + timestamp + path
        if query_string:
            message += "?" + query_string
        if body:
            message += body
        return hmac.new(self.api_secret.encode(), message.encode(), hashlib.sha256).hexdigest()

    def _headers(self, method: str, path: str, query_string: str = "", body: str = "") -> dict:
        timestamp = str(int(time.time()))
        signature = self._sign(method, path, timestamp, query_string, body)
        return {
            "api-key": self.api_key,
            "signature": signature,
            "timestamp": timestamp,
            "Content-Type": "application/json",
            "User-Agent": "Algogain/0.1",
        }

    async def get_product(self, symbol: str) -> dict | None:
        """Get product details by symbol."""
        path = "/v2/products"
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}{path}",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            for p in resp.json().get("result", []):
                if p.get("symbol") == symbol:
                    return p
        return None

    async def get_ticker(self, symbol: str) -> dict:
        """Get current ticker (last price, mark price, etc.)."""
        product = await self.get_product(symbol)
        if not product:
            raise ValueError(f"Product {symbol} not found")
        product_id = product["id"]

        path = f"/v2/tickers/{product_id}"
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}{path}",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            return resp.json().get("result", {})

    async def get_orderbook(self, product_id: int) -> dict:
        """Get L2 orderbook."""
        path = f"/v2/l2orderbook/{product_id}"
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}{path}",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            return resp.json().get("result", {})

    async def get_balances(self) -> dict:
        """Get wallet balances."""
        path = "/v2/wallet/balances"
        headers = self._headers("GET", path)
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(f"{self.base_url}{path}", headers=headers)
            resp.raise_for_status()
            data = resp.json()
        balances = {}
        for item in data.get("result", []):
            asset = item.get("asset_symbol", "unknown")
            balance = item.get("balance", "0")
            if float(balance) > 0:
                balances[asset] = {
                    "balance": balance,
                    "available_balance": item.get("available_balance", balance),
                }
        return balances

    async def _request(self, method: str, path: str, body_dict: dict | None = None, params: dict | None = None) -> dict:
        """Make an authenticated request using httpx.request() which supports content for all methods."""
        query_string = "&".join(f"{k}={v}" for k, v in params.items()) if params else ""
        body = json.dumps(body_dict, separators=(",", ":")) if body_dict else ""
        headers = self._headers(method, path, query_string=query_string, body=body)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.request(
                method=method,
                url=f"{self.base_url}{path}",
                headers=headers,
                content=body if body else None,
                params=params,
            )
            if resp.status_code >= 400:
                logger.error(
                    "Delta %s %s -> %s body=%s response=%s",
                    method, path, resp.status_code, body, resp.text,
                )
                raise httpx.HTTPStatusError(
                    f"{resp.status_code} {resp.reason_phrase}: {resp.text}",
                    request=resp.request,
                    response=resp,
                )
            return resp.json()

    async def place_order(
        self,
        product_id: int,
        side: str,
        size: float,
        order_type: str = "market_order",
        limit_price: float | None = None,
        reduce_only: bool = False,
        bracket_stop_loss: float | None = None,
        bracket_take_profit: float | None = None,
    ) -> dict:
        """Place an order on Delta Exchange.

        bracket_stop_loss / bracket_take_profit attach exchange-side
        market-triggered SL/TP orders to the resulting position; Delta manages
        their lifecycle (they close the whole position and auto-cancel when
        the position is gone).
        """
        body_dict = {
            "product_id": product_id,
            "side": side,
            "size": int(size),
            "order_type": order_type,
        }
        if order_type == "limit_order" and limit_price is not None:
            body_dict["limit_price"] = str(limit_price)
        if reduce_only:
            body_dict["reduce_only"] = True
        if bracket_stop_loss is not None:
            body_dict["bracket_stop_loss_price"] = str(bracket_stop_loss)
        if bracket_take_profit is not None:
            body_dict["bracket_take_profit_price"] = str(bracket_take_profit)
        if bracket_stop_loss is not None or bracket_take_profit is not None:
            body_dict["bracket_stop_trigger_method"] = "last_traded_price"

        result = await self._request("POST", "/v2/orders", body_dict=body_dict)
        order = result.get("result", {})
        logger.info(f"Order placed: {side} {size} contracts, type={order_type}, id={order.get('id')}")
        return order

    async def cancel_order(self, product_id: int, order_id: int) -> dict:
        """Cancel an open order."""
        body_dict = {"id": order_id, "product_id": product_id}
        result = await self._request("DELETE", "/v2/orders", body_dict=body_dict)
        return result.get("result", {})

    async def cancel_all_orders(self, product_id: int) -> dict:
        """Cancel all open orders for a product."""
        body_dict = {"product_id": product_id}
        result = await self._request("DELETE", "/v2/orders/all", body_dict=body_dict)
        return result.get("result", {})

    async def get_open_orders(self, product_id: int | None = None) -> list[dict]:
        """Get open orders."""
        path = "/v2/orders"
        params = {}
        if product_id:
            params["product_id"] = product_id

        query_string = "&".join(f"{k}={v}" for k, v in params.items()) if params else ""
        headers = self._headers("GET", path, query_string=query_string)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(f"{self.base_url}{path}", params=params, headers=headers)
            resp.raise_for_status()
            return resp.json().get("result", [])

    async def get_fills(self, product_id: int, page_size: int = 10) -> list[dict]:
        """Most recent fills for a product, newest first."""
        path = "/v2/fills"
        params = {"product_ids": str(product_id), "page_size": str(page_size)}
        query_string = "&".join(f"{k}={v}" for k, v in params.items())
        headers = self._headers("GET", path, query_string=query_string)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(f"{self.base_url}{path}", params=params, headers=headers)
            resp.raise_for_status()
            return resp.json().get("result", [])

    async def get_positions(self, product_id: int | None = None) -> list[dict]:
        """Get open positions."""
        path = "/v2/positions"
        params = {}
        if product_id:
            params["product_id"] = product_id

        query_string = "&".join(f"{k}={v}" for k, v in params.items()) if params else ""
        headers = self._headers("GET", path, query_string=query_string)

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(f"{self.base_url}{path}", params=params, headers=headers)
            resp.raise_for_status()
            return resp.json().get("result", [])
