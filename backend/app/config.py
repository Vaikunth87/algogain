from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    # Database
    DATABASE_URL: str = "postgresql+asyncpg://algogain:changeme@db:5432/algogain"

    # Redis
    REDIS_URL: str = "redis://redis:6379/0"

    # JWT
    JWT_SECRET_KEY: str = "changeme_jwt_secret_at_least_32_chars_long"
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 15
    JWT_REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    # Encryption
    MASTER_ENCRYPTION_KEY: str = "changeme_master_key_at_least_32_chars"

    # CORS
    CORS_ORIGINS: str = "http://localhost:3000,http://localhost"

    # Delta Exchange
    DELTA_EXCHANGE_BASE_URL: str = "https://api.india.delta.exchange"
    DELTA_EXCHANGE_TESTNET_URL: str = "https://cdn-ind.testnet.deltaex.org"
    DELTA_EXCHANGE_WS_URL: str = "wss://socket.india.delta.exchange"

    # CoinDCX
    COINDCX_BASE_URL: str = "https://api.coindcx.com"

    # Admin accounts (comma-separated emails) that see the internal testing
    # dashboard. Promoted to is_admin on startup.
    ADMIN_EMAILS: str = "bacchhu@gmail.com,prash.vij@gmail.com"

    # Telegram notifications (create a bot via @BotFather, get chat id).
    # Empty token = notifications are a no-op.
    TELEGRAM_BOT_TOKEN: str = ""
    TELEGRAM_CHAT_ID: str = ""
    # Shared secret in the TradingView webhook URL path so the endpoint can't
    # be spammed by anyone who guesses the route.
    TRADINGVIEW_WEBHOOK_SECRET: str = ""
    # when False the TV webhook only relays to Telegram; the polling
    # monitor is the sole executor (app-only test mode)
    TV_WEBHOOK_EXECUTION: bool = True

    # Signup policy: password registration is closed; accounts are created on
    # first OAuth login. A provider appears on the login page only when its
    # credentials below are configured.
    OPEN_SIGNUP: bool = False
    GOOGLE_OAUTH_CLIENT_ID: str = ""
    # SMTP for magic-link sign-in emails (Gmail: use an app password)
    SMTP_HOST: str = "smtp.gmail.com"
    SMTP_PORT: int = 587
    SMTP_USER: str = ""
    SMTP_PASSWORD: str = ""
    SMTP_FROM: str = ""
    APP_BASE_URL: str = "https://app.algogains.ai"
    FACEBOOK_APP_ID: str = ""
    FACEBOOK_APP_SECRET: str = ""
    APPLE_CLIENT_ID: str = ""

    @property
    def cors_origins_list(self) -> list[str]:
        return [origin.strip() for origin in self.CORS_ORIGINS.split(",")]

    @property
    def admin_emails_list(self) -> list[str]:
        return [e.strip().lower() for e in self.ADMIN_EMAILS.split(",") if e.strip()]

    model_config = {"env_file": ".env", "extra": "ignore"}


@lru_cache
def get_settings() -> Settings:
    return Settings()
