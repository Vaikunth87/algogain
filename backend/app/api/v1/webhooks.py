"""Webhook + notification-test endpoints.

- POST /webhooks/tradingview/{secret}: TradingView Pine-strategy alerts POST
  here (URL carries a shared secret); the payload is relayed to Telegram. This
  is the only supported way to get TradingView transaction events out — there
  is no TradingView account/trade API.
- POST /webhooks/telegram/test: admin-only, sends a test message so config can
  be verified from the app.
"""
import json

from fastapi import APIRouter, Depends, HTTPException, Request, status

from app.config import get_settings
from app.core.dependencies import get_admin_user
from app.models.user import User
from app.services.telegram import send_telegram, is_configured

router = APIRouter()
settings = get_settings()


@router.post("/tradingview/{secret}")
async def tradingview_alert(secret: str, request: Request):
    """Relay a TradingView alert to Telegram. The URL path carries a shared
    secret configured via TRADINGVIEW_WEBHOOK_SECRET."""
    expected = settings.TRADINGVIEW_WEBHOOK_SECRET
    if not expected or secret != expected:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid webhook secret")

    raw = (await request.body()).decode("utf-8", errors="replace").strip()
    # TradingView alerts can be plain text or JSON; render either.
    text = raw
    try:
        data = json.loads(raw)
        if isinstance(data, dict):
            text = "\n".join(f"{k}: {v}" for k, v in data.items())
    except Exception:
        pass

    delivered = await send_telegram(f"📈 <b>TradingView alert</b>\n{text}")
    return {"relayed": delivered, "configured": is_configured()}


@router.post("/telegram/test")
async def telegram_test(admin: User = Depends(get_admin_user)):
    """Send a test Telegram message (admin only) to verify configuration."""
    if not is_configured():
        return {"sent": False, "detail": "TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID not set on the server"}
    ok = await send_telegram("✅ Algogain Telegram notifications are working.")
    return {"sent": ok}
