from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.database import get_db
from app.core.dependencies import get_current_user
from app.core.security import (
    create_access_token,
    create_refresh_token,
    decode_token,
    hash_password,
    verify_password,
)
from app.models.user import User
from app.schemas.auth import (
    TokenRefresh,
    TokenResponse,
    UserLogin,
    UserRegister,
    UserResponse,
)

router = APIRouter()
settings = get_settings()


@router.post("/register", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
async def register(data: UserRegister, db: AsyncSession = Depends(get_db)):
    if not settings.OPEN_SIGNUP:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Password signup is closed — sign in with Google, Facebook, or Apple",
        )
    # Check if email already exists
    result = await db.execute(select(User).where(User.email == data.email))
    if result.scalar_one_or_none():
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email already registered")

    user = User(
        email=data.email,
        password_hash=hash_password(data.password),
        display_name=data.display_name,
    )
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user


@router.post("/login", response_model=TokenResponse)
async def login(data: UserLogin, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(User).where(User.email == data.email))
    user = result.scalar_one_or_none()

    if user is None or not verify_password(data.password, user.password_hash):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid email or password")

    if not user.is_active:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account is deactivated")

    return TokenResponse(
        access_token=create_access_token(user.id),
        refresh_token=create_refresh_token(user.id),
    )


@router.post("/refresh", response_model=TokenResponse)
async def refresh_token(data: TokenRefresh, db: AsyncSession = Depends(get_db)):
    payload = decode_token(data.refresh_token)

    if payload is None or payload.get("type") != "refresh":
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid refresh token")

    user_id = payload.get("sub")
    result = await db.execute(select(User).where(User.id == UUID(user_id)))
    user = result.scalar_one_or_none()

    if user is None or not user.is_active:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="User not found or inactive")

    return TokenResponse(
        access_token=create_access_token(user.id),
        refresh_token=create_refresh_token(user.id),
    )


@router.get("/me", response_model=UserResponse)
async def get_me(current_user: User = Depends(get_current_user)):
    return current_user


# --- OAuth sign-in (Google / Facebook / Apple) -------------------------------
# Signup happens implicitly: a verified OAuth identity whose email has no
# account yet gets one created. Password registration stays closed.

import secrets

import httpx

from app.core.security import hash_password as _hash_pw


@router.get("/oauth/providers")
async def oauth_providers():
    """Which providers the frontend should offer (and Google's client id)."""
    return {
        "google": bool(settings.GOOGLE_OAUTH_CLIENT_ID),
        "facebook": bool(settings.FACEBOOK_APP_ID and settings.FACEBOOK_APP_SECRET),
        "apple": bool(settings.APPLE_CLIENT_ID),
        "google_client_id": settings.GOOGLE_OAUTH_CLIENT_ID or None,
    }


async def _oauth_login(db: AsyncSession, email: str, name: str | None) -> TokenResponse:
    email = email.strip().lower()
    result = await db.execute(select(User).where(User.email == email))
    user = result.scalar_one_or_none()
    if user is None:
        user = User(
            email=email,
            # unusable random password: these accounts sign in via OAuth only
            password_hash=_hash_pw(secrets.token_hex(32)),
            display_name=name,
        )
        db.add(user)
        await db.commit()
        await db.refresh(user)
    if not user.is_active:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account is deactivated")
    return TokenResponse(
        access_token=create_access_token(user.id),
        refresh_token=create_refresh_token(user.id),
    )


@router.post("/oauth/google", response_model=TokenResponse)
async def oauth_google(payload: dict, db: AsyncSession = Depends(get_db)):
    """Sign in with a Google Identity Services ID token ({"credential": ...})."""
    if not settings.GOOGLE_OAUTH_CLIENT_ID:
        raise HTTPException(status_code=status.HTTP_501_NOT_IMPLEMENTED, detail="Google sign-in not configured")
    credential = payload.get("credential", "")
    if not credential:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Missing credential")
    # Google's tokeninfo endpoint validates signature, expiry and issuer
    async with httpx.AsyncClient(timeout=10) as client:
        resp = await client.get("https://oauth2.googleapis.com/tokeninfo",
                                params={"id_token": credential})
    if resp.status_code != 200:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid Google token")
    info = resp.json()
    if info.get("aud") != settings.GOOGLE_OAUTH_CLIENT_ID:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token issued for another app")
    if info.get("email_verified") not in (True, "true"):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Google email not verified")
    return await _oauth_login(db, info["email"], info.get("name"))


@router.post("/oauth/facebook", response_model=TokenResponse)
async def oauth_facebook(payload: dict, db: AsyncSession = Depends(get_db)):
    """Sign in with a Facebook login access token ({"access_token": ...})."""
    if not (settings.FACEBOOK_APP_ID and settings.FACEBOOK_APP_SECRET):
        raise HTTPException(status_code=status.HTTP_501_NOT_IMPLEMENTED, detail="Facebook sign-in not configured")
    token = payload.get("access_token", "")
    if not token:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Missing access_token")
    app_token = f"{settings.FACEBOOK_APP_ID}|{settings.FACEBOOK_APP_SECRET}"
    async with httpx.AsyncClient(timeout=10) as client:
        dbg = await client.get("https://graph.facebook.com/debug_token",
                               params={"input_token": token, "access_token": app_token})
        data = dbg.json().get("data", {}) if dbg.status_code == 200 else {}
        if not (data.get("is_valid") and data.get("app_id") == settings.FACEBOOK_APP_ID):
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid Facebook token")
        me = await client.get("https://graph.facebook.com/me",
                              params={"fields": "name,email", "access_token": token})
    profile = me.json() if me.status_code == 200 else {}
    if not profile.get("email"):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST,
                            detail="Facebook account has no email — use Google or Apple")
    return await _oauth_login(db, profile["email"], profile.get("name"))


@router.post("/oauth/apple", response_model=TokenResponse)
async def oauth_apple(payload: dict, db: AsyncSession = Depends(get_db)):
    """Sign in with an Apple ID token ({"id_token": ...})."""
    if not settings.APPLE_CLIENT_ID:
        raise HTTPException(status_code=status.HTTP_501_NOT_IMPLEMENTED, detail="Apple sign-in not configured")
    id_token = payload.get("id_token", "")
    if not id_token:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Missing id_token")
    from jose import jwt as jose_jwt
    async with httpx.AsyncClient(timeout=10) as client:
        keys = (await client.get("https://appleid.apple.com/auth/keys")).json()
    try:
        claims = jose_jwt.decode(id_token, keys, algorithms=["RS256"],
                                 audience=settings.APPLE_CLIENT_ID,
                                 issuer="https://appleid.apple.com")
    except Exception:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid Apple token")
    if not claims.get("email"):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Apple token carries no email")
    return await _oauth_login(db, claims["email"], payload.get("name"))


# --- Magic-link sign-in -------------------------------------------------------
# Login-only: a link is emailed ONLY for emails that already have an account,
# so this cannot be used to sign up (Google OAuth is the sole signup path).
# Tokens are 15-minute, single-use (jti burned in Redis on verify).

import uuid as _uuid
from datetime import datetime as _dt, timedelta as _td, timezone as _tz

import redis.asyncio as _aioredis
from jose import jwt as _jwt

from app.services.email import is_email_configured, send_email

_MAGIC_TTL_MIN = 15


@router.post("/magic-link")
async def request_magic_link(payload: dict, db: AsyncSession = Depends(get_db)):
    """Email a one-time sign-in link. Response is intentionally identical
    whether or not the address has an account (no user enumeration)."""
    email = (payload.get("email") or "").strip().lower()
    if not email or "@" not in email:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Enter a valid email")
    if not is_email_configured():
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                            detail="Email sign-in is not configured yet — use Google")
    generic = {"sent": True, "detail": "If that email has an account, a sign-in link is on its way. It expires in 15 minutes."}

    result = await db.execute(select(User).where(User.email == email))
    user = result.scalar_one_or_none()
    if user is None or not user.is_active:
        return generic  # same response; no email goes out

    token = _jwt.encode(
        {"sub": str(user.id), "type": "magic", "jti": str(_uuid.uuid4()),
         "exp": _dt.now(_tz.utc) + _td(minutes=_MAGIC_TTL_MIN)},
        settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)
    link = f"{settings.APP_BASE_URL}/auth/magic?token={token}"
    html = (
        f"<p>Click to sign in to <b>AlgoGains</b>:</p>"
        f'<p><a href="{link}">Sign in to AlgoGains</a></p>'
        f"<p>This link expires in {_MAGIC_TTL_MIN} minutes and works once. "
        f"If you didn't request it, ignore this email.</p>")
    await send_email(email, "Your AlgoGains sign-in link", html)
    return generic


@router.post("/magic/verify", response_model=TokenResponse)
async def verify_magic_link(payload: dict, db: AsyncSession = Depends(get_db)):
    token = payload.get("token", "")
    invalid = HTTPException(status_code=status.HTTP_401_UNAUTHORIZED,
                            detail="This sign-in link is invalid or has expired — request a new one")
    try:
        claims = _jwt.decode(token, settings.JWT_SECRET_KEY, algorithms=[settings.JWT_ALGORITHM])
    except Exception:
        raise invalid
    if claims.get("type") != "magic" or not claims.get("jti"):
        raise invalid

    r = _aioredis.from_url(settings.REDIS_URL)
    try:
        # first verify wins; replays see the burned jti
        fresh = await r.set(f"magic:used:{claims['jti']}", "1", nx=True,
                            ex=_MAGIC_TTL_MIN * 60 + 60)
    finally:
        await r.aclose()
    if not fresh:
        raise invalid

    user = await db.get(User, UUID(claims["sub"]))
    if user is None or not user.is_active:
        raise invalid
    return TokenResponse(
        access_token=create_access_token(user.id),
        refresh_token=create_refresh_token(user.id),
    )
