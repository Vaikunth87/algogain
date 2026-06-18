from abc import ABC, abstractmethod


class ExchangeClient(ABC):
    @abstractmethod
    async def get_balances(self, api_key: str, api_secret: str) -> dict:
        """Fetch account balances from the exchange."""
        ...

    @abstractmethod
    async def get_pairs(self, api_key: str | None = None, api_secret: str | None = None) -> list[str]:
        """Fetch available trading pairs."""
        ...

    @abstractmethod
    async def get_candles(
        self,
        pair: str,
        timeframe: str,
        start_time: int,
        end_time: int,
    ) -> list[dict]:
        """Fetch OHLCV candle data."""
        ...


def get_exchange_client(exchange: str, testnet: bool = False) -> ExchangeClient:
    if exchange == "delta_exchange":
        from app.services.exchange.delta_client import DeltaExchangeClient
        return DeltaExchangeClient(testnet=testnet)
    if exchange == "coindcx":
        from app.services.exchange.coindcx_client import CoinDCXClient
        return CoinDCXClient()
    raise ValueError(f"Unsupported exchange: {exchange}")
