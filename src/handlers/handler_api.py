#
# Copyright 2026 ABSA Group Limited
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

"""OpenAPI specification and Swagger UI documentation endpoint handler."""

import logging
import os
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class HandlerApi:
    """Manages the OpenAPI specification endpoint."""

    def __init__(self) -> None:
        self.api_spec: str = ""

    def with_api_definition_loaded(self) -> "HandlerApi":
        """Load the OpenAPI specification from api.yaml file.

        Returns:
            The current instance with loaded API definition.

        Raises:
            RuntimeError: If loading or reading the API specification fails.
        """
        # Normalize ".." lexically without resolving deployment symlinks.
        api_path = Path(os.path.abspath(__file__)).parents[2] / "api.yaml"  # noqa: PTH100

        try:
            with api_path.open(encoding="utf-8") as file:
                self.api_spec = file.read()

            if not self.api_spec:
                raise ValueError("API specification file is empty")

            logger.debug("Loaded API definition.", extra={"api_path": str(api_path)})
            return self
        except (FileNotFoundError, PermissionError, ValueError) as exc:
            logger.exception("Failed to load or read the API specification.", extra={"api_path": str(api_path)})
            raise RuntimeError("API specification initialization failed") from exc

    def get_api(self) -> dict[str, Any]:
        """Return the OpenAPI specification.

        Returns:
            API Gateway response with OpenAPI spec.
        """
        logger.debug("Handling GET API.")
        return {
            "statusCode": 200,
            "headers": {"Content-Type": "application/yaml"},
            "body": self.api_spec,
        }

    def get_docs(self) -> dict[str, Any]:
        """Return a Swagger UI HTML page for browsing the API spec.

        Returns:
            API Gateway response with Swagger UI HTML page.
        """
        logger.debug("Handling GET docs.")
        html = (
            "<!DOCTYPE html>\n"
            '<html lang="en">\n'
            "<head>\n"
            '  <meta charset="UTF-8">\n'
            "  <title>EventGate API Docs</title>\n"
            '  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css">\n'
            "</head>\n"
            "<body>\n"
            '  <div id="swagger-ui"></div>\n'
            '  <script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>\n'
            "  <script>\n"
            "    window.ui = SwaggerUIBundle({\n"
            '      url: "./api",\n'
            '      dom_id: "#swagger-ui"\n'
            "    });\n"
            "  </script>\n"
            "</body>\n"
            "</html>"
        )
        return {
            "statusCode": 200,
            "headers": {"Content-Type": "text/html"},
            "body": html,
        }
