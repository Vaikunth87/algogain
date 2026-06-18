"""CoinDCX REST client for account operations and market data.

CoinDCX API docs: https://docs.coindcx.com/
Auth: HMAC-SHA256 signature over the JSON body, sent as X-AUTH-SIGNATURE header.
"""

import hashlib
import hmac
import json
import logging
import time

import httpx

from app.config import get_settings
from app.services.exchange.base import ExchangeClient

settings = get_settings()
logger = logging.getLogger(__name__)


class CoinDCXClient(ExchangeClient):
    """Client for CoinDCX REST API."""

    def __init__(self):
        self.base_url = settings.COINDCX_BASE_URL

    def _sign(self, body: str, api_secret: str) -> str:
        """Create HMAC-SHA256 signature of the request body."""
        return hmac.new(
            api_secret.encode("utf-8"),
            body.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _auth_headers(self, body: str, api_key: str, api_secret: str) -> dict:
        signature = self._sign(body, api_secret)
        return {
            "X-AUTH-APIKEY": api_key,
            "X-AUTH-SIGNATURE": signature,
            "Content-Type": "application/json",
            "User-Agent": "Algogain/0.1",
        }

    async def get_balances(self, api_key: str, api_secret: str) -> dict:
        """Fetch account balances from CoinDCX."""
        timestamp = int(time.time() * 1000)
        body_dict = {"timestamp": timestamp}
        body = json.dumps(body_dict, separators=(",", ":"))
        headers = self._auth_headers(body, api_key, api_secret)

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
            locked = float(item.get("locked_balance", 0))
            if balance > 0 or locked > 0:
                balances[currency] = {
                    "balance": str(balance),
                    "locked": str(locked),
                    "available": str(balance - locked),
                }

        return balances

    async def get_pairs(self, api_key: str | None = None, api_secret: str | None = None) -> list[str]:
        """Fetch available trading pairs (market details)."""
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}/exchange/v1/markets_details",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            data = resp.json()

        pairs = []
        for market in data:
            symbol = market.get("symbol", "")
            status = market.get("status", "")
            if symbol and status == "active":
                pairs.append(symbol)

        return sorted(pairs)

    async def get_candles(
        self,
        pair: str,
        timeframe: str,
        start_time: int,
        end_time: int,
    ) -> list[dict]:
        """Fetch OHLCV candle data from CoinDCX.

        CoinDCX candle endpoint: GET /market_data/candles
        Params: pair, interval (1m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 8h, 1d, 3d, 1w, 1M)
        """
        # Map our timeframe format to CoinDCX format
        tf_map = {
            "1m": "1m", "5m": "5m", "15m": "15m", "30m": "30m",
            "1h": "1h", "2h": "2h", "4h": "4h", "1d": "1d",
        }
        interval = tf_map.get(timeframe, timeframe)

        params = {
            "pair": pair,
            "interval": interval,
            "startTime": start_time * 1000,  # CoinDCX expects milliseconds
            "endTime": end_time * 1000,
            "limit": 500,
        }

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}/market_data/candles",
                params=params,
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            data = resp.json()

        candles = []
        for candle in data:
            # CoinDCX returns [time, open, high, low, close, volume]
            if isinstance(candle, list) and len(candle) >= 6:
                candles.append({
                    "time": candle[0] // 1000,  # Convert ms to seconds
                    "open": candle[1],
                    "high": candle[2],
                    "low": candle[3],
                    "close": candle[4],
                    "volume": candle[5],
                })
            elif isinstance(candle, dict):
                candles.append({
                    "time": candle.get("time", candle.get("open_time", 0)),
                    "open": candle.get("open"),
                    "high": candle.get("high"),
                    "low": candle.get("low"),
                    "close": candle.get("close"),
                    "volume": candle.get("volume"),
                })

        return candles

    async def get_market_details(self, pair: str) -> dict | None:
        """Get market details for a specific pair."""
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}/exchange/v1/markets_details",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            data = resp.json()

        for market in data:
            if market.get("symbol") == pair or market.get("pair") == pair:
                return market
        return None

    async def get_ticker(self, pair: str) -> dict | None:
        """Get current ticker for a pair."""
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{self.base_url}/exchange/ticker",
                headers={"User-Agent": "Algogain/0.1"},
            )
            resp.raise_for_status()
            data = resp.json()

        for item in data:
            if item.get("market") == pair:
                return item
        return None
