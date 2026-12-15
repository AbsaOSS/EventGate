#
# Copyright 2025 ABSA Group Limited
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Token management and JWT verification handler."""

import base64
import logging
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import jwt
import requests
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey

from src.utils.constants import (
    SSL_CA_BUNDLE_KEY,
    TOKEN_PROVIDER_URL_KEY,
    TOKEN_PUBLIC_KEY_URL_KEY,
    TOKEN_PUBLIC_KEYS_URL_KEY,
)

logger = logging.getLogger(__name__)


class HandlerToken:
    """Manages token provider URL and public keys for JWT verification."""

    _REFRESH_INTERVAL = timedelta(minutes=28)

    def __init__(self, config: dict[str, Any]) -> None:
        self.provider_url: str = config.get(TOKEN_PROVIDER_URL_KEY, "")
        self.public_keys_url: str | None = config.get(TOKEN_PUBLIC_KEYS_URL_KEY) or config.get(TOKEN_PUBLIC_KEY_URL_KEY)
        self.public_keys: list[RSAPublicKey] = []
        self._last_loaded_at: datetime | None = None
        self.ssl_ca_bundle: str | bool = config.get(SSL_CA_BUNDLE_KEY, True)

    def _refresh_keys_if_needed(self) -> None:
        """Refresh the public keys if the refresh interval has passed."""
        logger.debug("Checking if the token public keys need refresh.")

        if self._last_loaded_at is None:
            return
        now = datetime.now(UTC)
        if now - self._last_loaded_at < self._REFRESH_INTERVAL:
            logger.debug("Token public keys are up to date, no refresh needed.")
            return
        try:
            logger.debug("Token public keys are stale, refreshing now.")
            self.with_public_keys_queried()
        except RuntimeError:
            logger.warning(
                "Token public key refresh failed, using existing keys.",
                extra={"public_key_count": len(self.public_keys)},
            )

    def with_public_keys_queried(self) -> "HandlerToken":
        """Load token public keys from the configured URL.

        Returns:
            The current instance with loaded public keys.

        Raises:
            RuntimeError: If fetching or deserializing the public keys fails.
        """
        logger.debug("Loading token public keys.")

        try:
            # Let Requests reject missing URLs through the existing exception boundary.
            response_json = requests.get(cast(str, self.public_keys_url), verify=self.ssl_ca_bundle, timeout=5).json()
            raw_keys: list[str] = []

            if isinstance(response_json, dict):
                if "keys" in response_json and isinstance(response_json["keys"], list):
                    raw_keys.extend(item["key"].strip() for item in response_json["keys"] if "key" in item)
                elif "key" in response_json:
                    raw_keys.append(response_json["key"].strip())

            if not raw_keys:
                raise KeyError(f"No public keys found in {self.public_keys_url} endpoint response")

            self.public_keys = [
                cast(RSAPublicKey, serialization.load_der_public_key(base64.b64decode(raw_key))) for raw_key in raw_keys
            ]
            logger.info("Loaded token public keys.", extra={"public_key_count": len(self.public_keys)})
            self._last_loaded_at = datetime.now(UTC)

            return self
        except (requests.RequestException, ValueError, KeyError, UnsupportedAlgorithm) as exc:
            logger.exception(
                "Failed to fetch or deserialize token public key.",
                extra={"public_keys_url": self.public_keys_url},
            )
            raise RuntimeError("Token public key initialization failed") from exc

    def decode_jwt(self, token_encoded: str) -> dict[str, Any]:
        """Decode and verify a JWT using the loaded public keys.

        Args:
            token_encoded: The encoded JWT token.

        Returns:
            The decoded JWT payload.

        Raises:
            jwt.PyJWTError: If verification fails for all public keys.
        """
        self._refresh_keys_if_needed()

        logger.debug("Decoding JWT.", extra={"public_key_count": len(self.public_keys)})
        for public_key in self.public_keys:
            try:
                return jwt.decode(token_encoded, public_key, algorithms=["RS256"])
            except jwt.PyJWTError:
                continue

        # DEBUG on purpose: the rejection itself is logged once by the calling handler, this line
        # only adds the key count for debugging key-rollover issues.
        logger.debug(
            "JWT verification failed for all public keys.",
            extra={"public_key_count": len(self.public_keys)},
        )
        raise jwt.PyJWTError("Verification failed for all public keys")

    def get_token_provider_info(self) -> dict[str, Any]:
        """Return a 303 redirect response to the token provider URL."""
        logger.debug("Handling GET Token.")
        return {"statusCode": 303, "headers": {"Location": self.provider_url}}

    @staticmethod
    def extract_token(event_headers: dict[str, str]) -> str:
        """Extract the bearer (custom/standard) token from event headers.

        Args:
            event_headers: The event headers.

        Returns:
            The extracted bearer token, or an empty string if not found.
        """
        if not event_headers:
            return ""

        # Normalize keys to lowercase for case-insensitive lookup
        lowered = {str(k).lower(): v for k, v in event_headers.items()}

        # Direct bearer header (raw token)
        if "bearer" in lowered and isinstance(lowered["bearer"], str):
            token_candidate = lowered["bearer"].strip()
            if token_candidate:
                return token_candidate

        # Authorization header with Bearer scheme
        auth_val = lowered.get("authorization", "")
        if not isinstance(auth_val, str):  # defensive
            return ""
        auth_val = auth_val.strip()
        if not auth_val:
            return ""

        # Case-insensitive match for 'Bearer ' prefix
        if not auth_val.lower().startswith("bearer "):
            return ""
        return auth_val[7:].strip()  # len('Bearer ')==7
