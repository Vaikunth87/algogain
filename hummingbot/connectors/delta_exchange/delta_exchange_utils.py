"""Utilities for Delta Exchange connector.

Handles trading pair format conversions between Hummingbot and Delta Exchange.
"""

from typing import Optional


# Cache for symbol <-> pair mapping
_symbol_to_pair: dict[str, str] = {}
_pair_to_symbol: dict[str, str] = {}
_symbol_to_product_id: dict[str, int] = {}


def hb_pair_to_delta_symbol(hb_pair: str) -> str:
    """Convert Hummingbot pair format to Delta Exchange symbol.

    Examples:
        "BTC-USD" -> "BTCUSD"
        "ETH-USD" -> "ETHUSD"
        "BTC-INR" -> "BTC_INR"
    """
    if hb_pair in _pair_to_symbol:
        return _pair_to_symbol[hb_pair]
    # Default: remove the dash
    return hb_pair.replace("-", "")


def delta_symbol_to_hb_pair(symbol: str) -> str:
    """Convert Delta Exchange symbol to Hummingbot pair format.

    Examples:
        "BTCUSD" -> "BTC-USD"
        "ETHUSD" -> "ETH-USD"
        "BTC_INR" -> "BTC-INR"
    """
    if symbol in _symbol_to_pair:
        return _symbol_to_pair[symbol]

    # Handle underscore-separated pairs (spot: BTC_INR)
    if "_" in symbol:
        return symbol.replace("_", "-")

    # Handle perpetual symbols (BTCUSD, ETHUSD, etc.)
    # Common quote currencies to split on
    for quote in ["USDT", "USD", "INR", "BTC", "ETH"]:
        if symbol.endswith(quote):
            base = symbol[: -len(quote)]
            if base:
                return f"{base}-{quote}"

    # Fallback: return as-is with a dash before last 3 chars
    if len(symbol) > 3:
        return f"{symbol[:-3]}-{symbol[-3:]}"
    return symbol


def register_symbol_mapping(symbol: str, hb_pair: str, product_id: int):
    """Register a symbol mapping learned from the exchange."""
    _symbol_to_pair[symbol] = hb_pair
    _pair_to_symbol[hb_pair] = symbol
    _symbol_to_product_id[symbol] = product_id


def get_product_id(symbol: str) -> Optional[int]:
    """Get the Delta Exchange product ID for a symbol."""
    return _symbol_to_product_id.get(symbol)


def get_product_id_for_hb_pair(hb_pair: str) -> Optional[int]:
    """Get the Delta Exchange product ID for a Hummingbot pair."""
    symbol = hb_pair_to_delta_symbol(hb_pair)
    return _symbol_to_product_id.get(symbol)
