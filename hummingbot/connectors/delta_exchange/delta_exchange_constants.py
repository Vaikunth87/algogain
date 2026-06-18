"""Constants for the Delta Exchange connector."""

from hummingbot.core.api_throttler.data_types import LinkedLimitWeightPair, RateLimit

# ── Base URLs ────────────────────────────────────────────────────────
DEFAULT_DOMAIN = "india"

REST_URLS = {
    "india": "https://api.india.delta.exchange",
    "testnet": "https://cdn-ind.testnet.deltaex.org",
}

WSS_URLS = {
    "india": "wss://socket.india.delta.exchange",
    "testnet": "wss://testnet-socket.delta.exchange",
}

# ── REST Endpoint Paths ─────────────────────────────────────────────
PRODUCTS_PATH = "/v2/products"
TICKER_PATH = "/v2/tickers"  # /{product_id}
ORDERBOOK_PATH = "/v2/l2orderbook"  # /{product_id}
RECENT_TRADES_PATH = "/v2/trades"  # /{product_id}
CANDLES_PATH = "/v2/history/candles"

# Authenticated
BALANCES_PATH = "/v2/wallet/balances"
ORDERS_PATH = "/v2/orders"
ORDERS_BATCH_PATH = "/v2/orders/batch"
CANCEL_ALL_PATH = "/v2/orders/all"
POSITIONS_PATH = "/v2/positions"
ORDER_HISTORY_PATH = "/v2/orders/history"
FILLS_PATH = "/v2/fills"
SERVER_TIME_PATH = "/v2/settings"

# ── WebSocket Channels ──────────────────────────────────────────────
WS_CHANNEL_ORDERBOOK = "l2_orderbook"
WS_CHANNEL_TRADES = "recent_trade"
WS_CHANNEL_TICKER = "mark_price"
WS_CHANNEL_USER_ORDERS = "orders"
WS_CHANNEL_USER_POSITIONS = "positions"
WS_CHANNEL_USER_FILLS = "user_trades"
WS_CHANNEL_USER_MARGINS = "margins"

# ── WebSocket Message Types ─────────────────────────────────────────
WS_TYPE_SUBSCRIBE = "subscribe"
WS_TYPE_UNSUBSCRIBE = "unsubscribe"
WS_TYPE_AUTH = "auth"

# ── Order Types ──────────────────────────────────────────────────────
ORDER_TYPE_LIMIT = "limit_order"
ORDER_TYPE_MARKET = "market_order"

# ── Order Sides ──────────────────────────────────────────────────────
SIDE_BUY = "buy"
SIDE_SELL = "sell"

# ── Order Statuses ───────────────────────────────────────────────────
ORDER_STATUS_OPEN = "open"
ORDER_STATUS_PENDING = "pending"
ORDER_STATUS_CLOSED = "closed"
ORDER_STATUS_CANCELLED = "cancelled"

# Status mapping to Hummingbot OrderState
DELTA_TO_HB_STATUS = {
    "open": "OPEN",
    "pending": "PENDING_CREATE",
    "closed": "FILLED",
    "cancelled": "CANCELED",
}

# ── Error Codes ──────────────────────────────────────────────────────
ORDER_NOT_FOUND_ERROR_CODE = "order_not_found"
TIMESTAMP_ERROR_CODE = "invalid_timestamp"

# ── Rate Limits ──────────────────────────────────────────────────────
# Delta Exchange: 10,000 points per 5-minute window
# Most endpoints cost 1 point, order placement costs 2
MAX_REQUESTS_PER_5MIN = 10000
RATE_LIMIT_INTERVAL = 300  # 5 minutes in seconds

# Rate limit IDs
PRODUCTS_LIMIT_ID = "Products"
TICKER_LIMIT_ID = "Ticker"
ORDERBOOK_LIMIT_ID = "Orderbook"
TRADES_LIMIT_ID = "Trades"
BALANCES_LIMIT_ID = "Balances"
ORDERS_LIMIT_ID = "Orders"
PLACE_ORDER_LIMIT_ID = "PlaceOrder"
CANCEL_ORDER_LIMIT_ID = "CancelOrder"
ORDER_HISTORY_LIMIT_ID = "OrderHistory"
FILLS_LIMIT_ID = "Fills"
SERVER_TIME_LIMIT_ID = "ServerTime"

RATE_LIMITS = [
    RateLimit(
        limit_id=PRODUCTS_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=TICKER_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=ORDERBOOK_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=TRADES_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=BALANCES_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=ORDERS_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=PLACE_ORDER_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=2,
    ),
    RateLimit(
        limit_id=CANCEL_ORDER_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=ORDER_HISTORY_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=FILLS_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
    RateLimit(
        limit_id=SERVER_TIME_LIMIT_ID,
        limit=MAX_REQUESTS_PER_5MIN,
        time_interval=RATE_LIMIT_INTERVAL,
        weight=1,
    ),
]

# ── Trading Pair Format ──────────────────────────────────────────────
# Delta Exchange uses symbols like "BTCUSD", "ETHUSD" (perpetuals)
# and "BTC_INR", "ETH_INR" (spot)
# Hummingbot uses "BTC-USD" format
# We need to convert between these formats

# WebSocket ping interval (seconds)
WS_HEARTBEAT_INTERVAL = 25
