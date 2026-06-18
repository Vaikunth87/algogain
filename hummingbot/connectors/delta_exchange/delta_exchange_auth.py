"""Delta Exchange authentication for REST and WebSocket.

Delta Exchange uses HMAC-SHA256 signing:
- Signature = HMAC_SHA256(secret, method + timestamp + path + query_string + body)
- Headers: api-key, timestamp, signature
"""

import hashlib
import hmac
import time
from typing import Any, Dict, Optional
from urllib.parse import urlparse

from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.connections.data_types import RESTRequest, WSRequest


class DeltaExchangeAuth(AuthBase):
    def __init__(self, api_key: str, api_secret: str, time_provider: Optional[TimeSynchronizer] = None):
        super().__init__()
        self._api_key = api_key
        self._api_secret = api_secret
        self._time_provider = time_provider

    def _get_timestamp(self) -> str:
        if self._time_provider:
            return str(int(self._time_provider.time()))
        return str(int(time.time()))

    def _generate_signature(
        self,
        method: str,
        path: str,
        timestamp: str,
        query_string: str = "",
        body: str = "",
    ) -> str:
        """Generate HMAC-SHA256 signature per Delta Exchange spec.

        message = method + timestamp + path[?query_string][body]
        """
        message = method + timestamp + path
        if query_string:
            message += "?" + query_string
        if body:
            message += body

        return hmac.new(
            self._api_secret.encode("utf-8"),
            message.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    async def rest_authenticate(self, request: RESTRequest) -> RESTRequest:
        """Add authentication headers to a REST request."""
        timestamp = self._get_timestamp()

        # Parse the URL to get path and query string
        parsed = urlparse(str(request.url))
        path = parsed.path
        query_string = parsed.query or ""
        body = request.data if request.data else ""
        method = request.method.value.upper() if request.method else "GET"

        signature = self._generate_signature(
            method=method,
            path=path,
            timestamp=timestamp,
            query_string=query_string,
            body=body,
        )

        headers = request.headers or {}
        headers.update({
            "api-key": self._api_key,
            "timestamp": timestamp,
            "signature": signature,
            "Content-Type": "application/json",
            "User-Agent": "hummingbot-algogain/1.0",
        })
        request.headers = headers
        return request

    async def ws_authenticate(self, request: WSRequest) -> WSRequest:
        """WebSocket authentication is handled via a separate auth message
        after connection, not via the connection request itself."""
        return request

    def get_ws_auth_payload(self) -> Dict[str, Any]:
        """Generate the authentication payload for Delta Exchange WebSocket.

        Send this as a message after connecting:
        {
            "type": "auth",
            "payload": {
                "api-key": "...",
                "signature": "...",
                "timestamp": "..."
            }
        }
        """
        timestamp = self._get_timestamp()
        # For WS auth, Delta Exchange signs: GET + timestamp + /live
        method = "GET"
        path = "/live"
        signature = self._generate_signature(method, path, timestamp)

        return {
            "type": "auth",
            "payload": {
                "api-key": self._api_key,
                "signature": signature,
                "timestamp": timestamp,
            }
        }
