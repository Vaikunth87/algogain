"""Telegram notification service.

Sends messages via the Telegram Bot API. Configured through TELEGRAM_BOT_TOKEN
and TELEGRAM_CHAT_ID; if either is unset, sends are a silent no-op so the rest
of the app runs fine without Telegram set up.
"""

import logging

import httpx

from app.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


def is_configured() -> bool:
    return bool(settings.TELEGRAM_BOT_TOKEN and settings.TELEGRAM_CHAT_ID)


async def send_telegram(text: str, chat_id: str | None = None) -> bool:
    """Send a Telegram message. Returns True if delivered, False otherwise.

    Never raises — a notification failure must not affect trading.
    """
    token = settings.TELEGRAM_BOT_TOKEN
    chat = chat_id or settings.TELEGRAM_CHAT_ID
    if not token or not chat:
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.post(url, json={
                "chat_id": chat,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            })
        if resp.status_code == 400 and "can't parse entities" in resp.text:
            # malformed HTML in the message (e.g. exception text with <angle
            # brackets>) — never drop an alert over formatting: resend plain
            async with httpx.AsyncClient(timeout=10) as client:
                resp = await client.post(url, json={
                    "chat_id": chat,
                    "text": text,
                    "disable_web_page_preview": True,
                })
        if resp.status_code != 200:
            logger.warning(f"Telegram send failed {resp.status_code}: {resp.text[:200]}")
            return False
        return True
    except Exception as e:
        logger.warning(f"Telegram send error: {e}")
        return False


def format_trade(strategy_name: str, side: str, size, price, symbol: str,
                 is_paper: bool, reason: str | None = None) -> str:
    """Human-readable trade notification."""
    emoji = "🟢" if side.lower() == "buy" else "🔴"
    mode = "📝 PAPER" if is_paper else "💰 LIVE"
    lines = [
        f"{emoji} <b>{side.upper()}</b> · {symbol}  ({mode})",
        f"Strategy: <b>{strategy_name}</b>",
        f"Size: {size}   Price: ${price:,.2f}",
    ]
    if reason:
        lines.append(f"Trigger: {reason}")
    return "\n".join(lines)
