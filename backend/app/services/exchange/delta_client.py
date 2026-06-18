import hashlib
import hmac
import time

import httpx

from app.config import get_settings
from app.services.exchange.base import ExchangeClient

settings = get_settings()


class DeltaExchangeClient(ExchangeClient):
    """Client for Delta Exchange India REST API."""

    def __init__(self, testnet: bool = False):
        if testnet:
            self.base_url = settings.DELTA_EXCHANGE_TESTNET_URL
        else:
            self.base_url = settings.DELTA_EXCHANGE_BASE_URL

    def _generate_signature(self, method: str, path: str, query_string: str, body: str, api_secret: str, timestamp: str) -> str:
        message = method + timestamp + path
        if query_string:
            message += "?" + query_string
        if body:
            message += body
        return hmac.new(api_secret.encode(), message.encode(), hashlib.sha256).hexdigest()

    def _auth_headers(self, method: str, path: str, api_key: str, api_secret: str, query_string: str = "", body: str = "") -> dict:
        timestamp = str(int(time.time()))
        signature = self._generate_signature(method, path, query_string, body, api_secret, timestamp)
        return {
            "api-key": api_key,
            "signature": signature,
            "timestamp": timestamp,
            "Content-Type": "application/json",
            "User-Agent": "Algogain/0.1",
        }

    async def get_balances(self, api_key: str, api_secret: str) -> dict:
        path = "/v2/wallet/balances"
        headers = self._auth_headers("GET", path, api_key, api_secret)

        async with httpx.AsyncClient() as client:
            response = await client.get(f"{self.base_url}{path}", headers=headers)
            response.raise_for_status()
            data = response.json()

        balances = {}
        for item in data.get("result", []):
            asset = item.get("asset_symbol", item.get("asset_id", "unknown"))
            balance = item.get("balance", "0")
            if float(balance) > 0:
                balances[asset] = balance

        return balances

    async def get_pairs(self, api_key: str | None = None, api_secret: str | None = None) -> list[str]:
        path = "/v2/products"

        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{self.base_url}{path}",
                headers={"User-Agent": "Algogain/0.1"},
            )
            response.raise_for_status()
            data = response.json()

        pairs = []
        for product in data.get("result", []):
            symbol = product.get("symbol", "")
            if symbol:
                pairs.append(symbol)

        return pairs

    async def get_candles(
        self,
        pair: str,
        timeframe: str,
        start_time: int,
        end_time: int,
    ) -> list[dict]:
        path = "/v2/history/candles"
        params = {
            "resolution": timeframe,
            "symbol": pair,
            "start": str(start_time),
            "end": str(end_time),
        }
        query_string = "&".join(f"{k}={v}" for k, v in sorted(params.items()))

        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{self.base_url}{path}",
                params=params,
                headers={"User-Agent": "Algogain/0.1"},
            )
            response.raise_for_status()
            data = response.json()

        candles = []
        for candle in data.get("result", []):
            candles.append({
                "time": candle.get("time"),
                "open": candle.get("open"),
                "high": candle.get("high"),
                "low": candle.get("low"),
                "close": candle.get("close"),
                "volume": candle.get("volume"),
            })

        return candles
