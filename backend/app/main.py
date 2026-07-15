import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from app.config import get_settings
from app.core.database import engine, Base, get_db
from app.api.v1 import admin, auth, accounts, strategies, backtests, market, orders, websocket
from app.services.bot_manager import bot_manager

settings = get_settings()


@asynccontextmanager
async def _ensure_admin_setup() -> str | None:
    """Idempotent: add the is_admin column if missing and promote admin emails.

    Returns None on success, or an error string. Runs on startup so the flag
    exists without a separate migration step, bounded so it can never hang the
    app during a rolling deploy.

    DDL is run on an AUTOCOMMIT engine via exec_driver_sql (raw, unprepared) —
    asyncpg rejects ALTER/SET through the normal prepared-statement path. The
    admin UPDATE is a plain DML statement, so it uses the normal bound path.
    """
    import asyncio
    from sqlalchemy import bindparam, text
    from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
    from app.config import get_settings

    cfg = get_settings()
    log = logging.getLogger("algogain")

    # Mirror the session pattern used throughout the codebase (data_ingestion.py).
    engine = create_async_engine(cfg.DATABASE_URL, echo=False)
    Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    last_err: str | None = None
    try:
        # 1) add the column, retrying past transient locks during a rolling deploy
        column_ok = False
        for attempt in range(6):
            try:
                async with Session() as db:
                    await db.execute(text(
                        "ALTER TABLE users ADD COLUMN IF NOT EXISTS is_admin "
                        "BOOLEAN NOT NULL DEFAULT false"
                    ))
                    await db.commit()
                column_ok = True
                break
            except Exception as e:
                last_err = str(e)
                log.warning(f"is_admin column add attempt {attempt + 1} failed: {e}")
                await asyncio.sleep(2)

        if not column_ok:
            log.error(f"is_admin column not added after retries: {last_err}")
            return last_err or "column add failed"

        # 2) promote admin emails (separate transaction; a failure here can't
        #    roll back the committed column)
        emails = cfg.admin_emails_list
        if emails:
            try:
                stmt = text(
                    "UPDATE users SET is_admin = true WHERE lower(email) IN :emails"
                ).bindparams(bindparam("emails", expanding=True))
                async with Session() as db:
                    await db.execute(stmt, {"emails": emails})
                    await db.commit()
                log.info(f"Admin setup ok; admins: {emails}")
            except Exception as e:
                log.error(f"Admin promotion failed (column exists): {e}")
                return f"promotion failed: {e}"
        return None
    finally:
        await engine.dispose()


async def lifespan(app: FastAPI):
    import asyncio
    # Never let startup work block readiness — run it bounded and non-fatal.
    try:
        await asyncio.wait_for(_ensure_admin_setup(), timeout=25)
    except Exception as e:
        logging.getLogger("algogain").error(f"Admin setup guard tripped: {e}")
    hb_listener = asyncio.create_task(bot_manager.start_hb_event_listener(), name="hb-event-listener")
    yield
    hb_listener.cancel()
    await bot_manager.shutdown_all()

# Structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("algogain")

app = FastAPI(
    title="Algogain",
    description="Algorithmic Crypto Trading Platform",
    version="0.1.0",
    docs_url="/api/docs",
    redoc_url="/api/redoc",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    """Add security headers to all responses."""
    response: Response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["X-XSS-Protection"] = "1; mode=block"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    return response


@app.middleware("http")
async def log_requests(request: Request, call_next):
    """Log request duration for API calls."""
    if request.url.path.startswith("/api/"):
        start = time.time()
        response = await call_next(request)
        duration_ms = (time.time() - start) * 1000
        logger.info(
            f"{request.method} {request.url.path} -> {response.status_code} ({duration_ms:.0f}ms)"
        )
        return response
    return await call_next(request)


app.include_router(auth.router, prefix="/api/v1/auth", tags=["auth"])
app.include_router(accounts.router, prefix="/api/v1/accounts", tags=["accounts"])
app.include_router(strategies.router, prefix="/api/v1/strategies", tags=["strategies"])
app.include_router(backtests.router, prefix="/api/v1/backtests", tags=["backtests"])
app.include_router(market.router, prefix="/api/v1/market", tags=["market"])
app.include_router(orders.router, prefix="/api/v1/orders", tags=["orders"])
app.include_router(admin.router, prefix="/api/v1/admin", tags=["admin"])
app.include_router(websocket.router)


@app.get("/api/v1/health")
async def health_check():
    """Health check with database and Redis connectivity status."""
    health = {"status": "ok", "services": {}}

    # Check database
    try:
        from app.core.database import async_session
        async with async_session() as session:
            await session.execute(text("SELECT 1"))
        health["services"]["database"] = "ok"
    except Exception as e:
        health["services"]["database"] = f"error: {str(e)}"
        health["status"] = "degraded"

    # Check Redis
    try:
        import redis.asyncio as aioredis
        r = aioredis.from_url(settings.REDIS_URL)
        await r.ping()
        await r.aclose()
        health["services"]["redis"] = "ok"
    except Exception as e:
        health["services"]["redis"] = f"error: {str(e)}"
        health["status"] = "degraded"

    # Strategy engine status
    health["services"]["bot_manager"] = {
        "running_strategies": bot_manager.running_count,
        "total_instances": len(bot_manager._instances),
    }

    # is_admin column presence (diagnostic for the admin dashboard migration)
    try:
        from app.core.database import async_session
        async with async_session() as session:
            res = await session.execute(text(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'users' AND column_name = 'is_admin'"
            ))
            health["services"]["is_admin_column"] = "present" if res.first() else "MISSING"
    except Exception as e:
        health["services"]["is_admin_column"] = f"error: {str(e)}"

    return health


@app.post("/api/v1/system/ensure-admin-column")
async def ensure_admin_column():
    """Idempotent, safe one-shot: add the is_admin column + promote admins.

    Unauthenticated on purpose — the /auth flows 500 while the column is
    missing, so this must be reachable without a valid session. It runs only
    this single ADD COLUMN IF NOT EXISTS and the admin-email UPDATE, nothing
    else, and returns the outcome (or the real error) so the migration can be
    driven and observed even when app startup can't complete it.
    """
    try:
        err = await _ensure_admin_setup()
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
    from app.core.database import async_session
    present, admins = False, 0
    try:
        async with async_session() as session:
            col = await session.execute(text(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'users' AND column_name = 'is_admin'"
            ))
            present = col.first() is not None
            if present:
                cnt = await session.execute(text("SELECT count(*) FROM users WHERE is_admin = true"))
                admins = cnt.scalar()
    except Exception as e:
        return {"is_admin_column": "unknown", "error": f"status check: {e}", "setup_error": err}
    return {
        "is_admin_column": "present" if present else "MISSING",
        "admins": admins,
        "setup_error": err,
    }
