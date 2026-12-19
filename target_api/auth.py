import json
import logging
import os
from datetime import datetime
from typing import Any, Dict

from target_hotglue.auth import Authenticator
import requests

from target_api.constants import ACCESS_TOKEN, CODE_KEY, ORG_ID_KEY


class Cbx1Authenticator(Authenticator):
    """API Authenticator for JWT flows."""

    def __init__(self, target, state) -> None:
        self._config: Dict[str, Any] = target._config
        self.logger: logging.Logger = target.logger
        self._auth_endpoint = os.getenv("BASE_URL") + "api/g/v1/auth/tokens"
        self._target = target
        self.state = state
        self.config_file = target.config_file

    @property
    def oauth_request_body(self) -> dict:
        return {
            "authenticationType": "ACCESS_KEY",
            "code": self._config.get(CODE_KEY),
            "orgId": self._config.get(ORG_ID_KEY),
        }

    def is_token_valid(self) -> bool:
        access_token = self._config.get(ACCESS_TOKEN)
        now = round(datetime.utcnow().timestamp())
        expires_in = self._config.get("expires_in")
        if expires_in is not None:
            expires_in = int(expires_in)
        if not access_token:
            return False
        if not expires_in:
            return False
        return (expires_in - now) >= 120

    @property
    def auth_headers(self) -> dict:
        if not self.is_token_valid():
            self.update_access_token()
        result = {"Authorization": f"Bearer {self._config.get(ACCESS_TOKEN)}"}
        return result

    def invalidate(self) -> None:
        self._config.pop(ACCESS_TOKEN, None)

    def update_access_token(self) -> None:
        try:
            token_response = requests.get(
                self._auth_endpoint, params=self.oauth_request_body, timeout=30
            )
            token_response.raise_for_status()
            token_json = token_response.json()["data"]
            token = token_json["sessionToken"]
            expires_in = round(datetime.utcnow().timestamp()) + token_json["maxAge"]
            if not token:
                raise ValueError("Missing session token")
        except requests.RequestException as exc:
            # Request errors can include the access key in the URL.
            reason = type(exc).__name__
            if isinstance(exc, requests.HTTPError) and exc.response is not None:
                reason = f"HTTP {exc.response.status_code}"
            raise SystemExit(f"Failed OAuth login ({reason}). Stopping export.") from None
        except (KeyError, TypeError, ValueError):
            raise SystemExit("Failed OAuth login (invalid token response). Stopping export.") from None

        self._config[ACCESS_TOKEN] = token
        self._config["expires_in"] = expires_in
        self.logger.info("OAuth authorization attempt was successful.")
