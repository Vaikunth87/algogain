from celery import Celery
from celery.schedules import crontab

from app.config import get_settings

settings = get_settings()

celery_app = Celery(
    "algogain",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    beat_schedule={
        "fetch-1h-candles": {
            "task": "ingest.fetch_latest_candles",
            "schedule": 3600.0,
            "args": ("1h",),
        },
        "fetch-1d-candles": {
            "task": "ingest.fetch_latest_candles",
            "schedule": 86400.0,
            "args": ("1d",),
        },
        # Nightly archive: append new candles across all archive timeframes and
        # heal gaps. Delta only serves ~2.5 years of history, so anything not
        # captured here ages out of the API permanently.
        "daily-archive-sync": {
            "task": "ingest.daily_sync",
            "schedule": crontab(hour=2, minute=30),  # 02:30 UTC = 08:00 IST
        },
        "daily-summary": {
            "task": "signals.daily_summary",
            "schedule": crontab(hour=13, minute=0),  # 13:00 UTC = 18:30 IST
        },
        "live-signal-check": {
            "task": "signals.check_live",
            "schedule": 1.0,  # detection lag is live slippage; a Redis
            # single-flight lock in the task drops overlapping ticks, and
            # expires keeps a busy worker from draining a stale backlog
            "options": {"expires": 3.0},
        },
    },
)

# Explicitly import task modules so they register with celery_app
import app.tasks.ingest  # noqa: F401, E402
import app.tasks.backtest  # noqa: F401, E402
import app.tasks.signals  # noqa: F401, E402
