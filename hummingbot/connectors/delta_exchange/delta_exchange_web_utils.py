"""Web utilities for Delta Exchange connector.

Provides factory builders for REST and WebSocket assistants,
URL construction, and throttler setup.
"""

from typing import Callable, Optional

from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory

from . import delta_exchange_constants as CONSTANTS


def rest_url(path: str, domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    """Build a full REST API URL."""
    base = CONSTANTS.REST_URLS.get(domain, CONSTANTS.REST_URLS[CONSTANTS.DEFAULT_DOMAIN])
    return f"{base}{path}"


def wss_url(domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    """Get the WebSocket URL for the given domain."""
    return CONSTANTS.WSS_URLS.get(domain, CONSTANTS.WSS_URLS[CONSTANTS.DEFAULT_DOMAIN])


def build_api_factory(
    throttler: Optional[AsyncThrottler] = None,
    time_synchronizer: Optional[TimeSynchronizer] = None,
    time_provider: Optional[Callable] = None,
    auth: Optional[AuthBase] = None,
) -> WebAssistantsFactory:
    """Build a WebAssistantsFactory with throttler and optional auth."""
    throttler = throttler or AsyncThrottler(CONSTANTS.RATE_LIMITS)
    api_factory = WebAssistantsFactory(
        throttler=throttler,
        auth=auth,
    )
    return api_factory


def build_api_factory_without_time_synchronizer_pre_processor(
    throttler: Optional[AsyncThrottler] = None,
    auth: Optional[AuthBase] = None,
) -> WebAssistantsFactory:
    """Build a factory without time sync (used during initial time sync bootstrap)."""
    throttler = throttler or AsyncThrottler(CONSTANTS.RATE_LIMITS)
    api_factory = WebAssistantsFactory(
        throttler=throttler,
        auth=auth,
    )
    return api_factory


async def api_request(
    path: str,
    api_factory: Optional[WebAssistantsFactory] = None,
    throttler: Optional[AsyncThrottler] = None,
    time_synchronizer: Optional[TimeSynchronizer] = None,
    domain: str = CONSTANTS.DEFAULT_DOMAIN,
    method: RESTMethod = RESTMethod.GET,
    params: Optional[dict] = None,
    data: Optional[str] = None,
    headers: Optional[dict] = None,
    is_auth_required: bool = False,
    limit_id: Optional[str] = None,
) -> dict:
    """Make a REST API request using the web assistants framework."""
    if api_factory is None:
        api_factory = build_api_factory(throttler, time_synchronizer)

    rest_assistant = await api_factory.get_rest_assistant()
    url = rest_url(path, domain)

    local_headers = {"Content-Type": "application/json", "User-Agent": "hummingbot-algogain/1.0"}
    if headers:
        local_headers.update(headers)

    response = await rest_assistant.execute_request(
        url=url,
        params=params,
        data=data,
        method=method,
        is_auth_required=is_auth_required,
        headers=local_headers,
        throttler_limit_id=limit_id or path,
    )

    return response
