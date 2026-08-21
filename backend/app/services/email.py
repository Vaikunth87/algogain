"""Transactional email via SMTP (Gmail app-password friendly).

Unconfigured (no SMTP_USER/SMTP_PASSWORD) → is_email_configured() is False and
send_email is a no-op returning False; callers decide how to degrade.
"""
import asyncio
import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from app.config import get_settings

settings = get_settings()
logger = logging.getLogger(__name__)


def is_email_configured() -> bool:
    return bool(settings.SMTP_USER and settings.SMTP_PASSWORD)


def _send_sync(to: str, subject: str, html: str) -> bool:
    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = settings.SMTP_FROM or settings.SMTP_USER
    msg["To"] = to
    msg.attach(MIMEText(html, "html"))
    with smtplib.SMTP(settings.SMTP_HOST, settings.SMTP_PORT, timeout=15) as server:
        server.starttls()
        server.login(settings.SMTP_USER, settings.SMTP_PASSWORD)
        server.sendmail(msg["From"], [to], msg.as_string())
    return True


async def send_email(to: str, subject: str, html: str) -> bool:
    """Send an email; never raises (log + False on failure)."""
    if not is_email_configured():
        logger.warning("send_email skipped: SMTP not configured")
        return False
    try:
        return await asyncio.to_thread(_send_sync, to, subject, html)
    except Exception as ex:
        logger.error(f"send_email to {to} failed: {ex}")
        return False
