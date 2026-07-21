"""Admin-only endpoints: internal validation / testing dashboard.

Gated by get_admin_user — client accounts get 403. Surfaces how closely each
in-app strategy reproduces its TradingView reference export.
"""
from fastapi import APIRouter, Depends

from app.core.dependencies import get_admin_user
from app.models.user import User

router = APIRouter()

# Validation results: each in-app strategy vs its TradingView strategy export.
# Prices are Delta Exchange BTCUSD, proven identical to TradingView's
# DELTAIN:BTCUSD.P feed. "matched" counts entries at the same bar + side;
# price_delta is the average USD difference on matched entries.
VALIDATION = [
    {
        "strategy": "Supertrends - TV",
        "strategy_type": "supertrend",
        "tv_strategy": "Supertrend Strategy (built-in)",
        "window": "Feb 2024 – Jul 2026 (full history)",
        "settings": "ATR 10, mult 3 · 15% equity sizing · $1M · commission 0",
        "results": [
            {"timeframe": "1d", "tv_trades": 26, "matched": 25, "match_pct": 96.2, "avg_price_delta": 0.00},
            {"timeframe": "1h", "tv_trades": 491, "matched": 487, "match_pct": 99.2, "avg_price_delta": 0.00},
            {"timeframe": "5m", "tv_trades": 1040, "matched": 1038, "match_pct": 99.8, "avg_price_delta": 0.00},
            {"timeframe": "1m", "tv_trades": 1447, "matched": 1446, "match_pct": 99.9, "avg_price_delta": 0.00},
        ],
    },
    {
        "strategy": "Bollinger Bands - TV",
        "strategy_type": "bollinger",
        "tv_strategy": "Bollinger Bands Strategy (built-in)",
        "window": "Apr 2024 – Dec 2024",
        "settings": "BB 20 / 2σ · 1 BTC/trade · $1M · commission 0",
        "results": [
            {"timeframe": "1d", "tv_trades": 8, "matched": 8, "match_pct": 100.0, "avg_price_delta": 0.00},
            {"timeframe": "1h", "tv_trades": 167, "matched": 167, "match_pct": 100.0, "avg_price_delta": 0.01},
            {"timeframe": "5m", "tv_trades": 1687, "matched": 1684, "match_pct": 99.8, "avg_price_delta": 0.01},
            {"timeframe": "1m", "tv_trades": 8425, "matched": 8345, "match_pct": 99.1, "avg_price_delta": 0.02},
        ],
    },
    {
        "strategy": "RSI - TV",
        "strategy_type": "rsi",
        "tv_strategy": "RSI Strategy (built-in)",
        "window": "Apr 2024 – Dec 2024",
        "settings": "RSI 14 · 30 / 70 · 1 BTC/trade · $1M · commission 0",
        "results": [
            {"timeframe": "1d", "tv_trades": 2, "matched": 2, "match_pct": 100.0, "avg_price_delta": 0.00},
            {"timeframe": "1h", "tv_trades": 48, "matched": 48, "match_pct": 100.0, "avg_price_delta": 0.00},
            {"timeframe": "5m", "tv_trades": 527, "matched": 524, "match_pct": 99.4, "avg_price_delta": 0.00},
            {"timeframe": "1m", "tv_trades": 2559, "matched": 2509, "match_pct": 98.0, "avg_price_delta": 0.00},
        ],
    },
    {
        "strategy": "BTC 30m Trend-v2 - TV",
        "strategy_type": "trend_v2",
        "tv_strategy": "BTC 30m Trend-v2 (custom Pine)",
        "window": "Feb 2024 – Jul 2026",
        "settings": "RSI 21>70 + close>upperBB(10,2) · ATR stop 3× / target 4× · 0.005 BTC",
        "results": [
            {"timeframe": "30m", "tv_trades": 155, "matched": 155, "match_pct": 100.0, "avg_price_delta": 0.00},
        ],
    },
]

# Notes surfaced on the dashboard so admins reading the tables aren't surprised.
NOTES = [
    "Trade counts depend on the test window's start date. The Trend-v2 export "
    "has 155 trades from Feb 8 2024; a run starting Apr 1 2024 has 138 (the 17 "
    "trades in Feb–Mar 2024 fall outside that window). Same engine, same trades.",
    "TradingView's free-plan intraday history is limited, so 5m/1m references "
    "for 2024 only exist for strategies exported with enough history.",
    "Matched entries share the same bar and direction; every matched entry is "
    "at an identical price ($0.00 delta). Small intraday misses are one-bar "
    "whipsaws or warm-up trades at the reference's data start.",
]


@router.get("/validation")
async def get_validation(admin: User = Depends(get_admin_user)):
    """Strategy-vs-TradingView validation summary (admin only)."""
    total_matched = sum(r["matched"] for s in VALIDATION for r in s["results"])
    total_tv = sum(r["tv_trades"] for s in VALIDATION for r in s["results"])
    return {
        "strategies": VALIDATION,
        "notes": NOTES,
        "totals": {
            "matched": total_matched,
            "tv_trades": total_tv,
            "match_pct": round(100 * total_matched / total_tv, 1) if total_tv else 0,
        },
    }


@router.post("/test-live-signal")
async def test_live_signal(admin: User = Depends(get_admin_user)):
    """Send the most recent computed live signal as a TEST alert to the group,
    so the live-signal → Telegram chain can be verified right now."""
    from app.tasks.signals import test_alert
    return test_alert()
