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

"""Handler for the /stats/{topic_name}/query/{query_name} endpoint."""

import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

from src.readers.reader_postgres import QueryConfigurationError, ReaderPostgres
from src.utils.constants import POSTGRES_DEFAULT_LIMIT, SUPPORTED_STATS_TOPICS
from src.utils.utils import (
    build_aggregations_response,
    build_breakdowns_response,
    build_error_response,
    build_success_response,
    resolve_request_topic,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class QueryParams:
    """Validated parameters shared by named queries.
    Attributes:
        timestamp_start: Start of time window in epoch milliseconds, or `None` for the default.
        timestamp_end: End of time window in epoch milliseconds, or `None` for the default.
        source_app: Exact source application filter, or `None` for all applications.
        tenant_id: Exact raw tenant identifier filter, or `None` for all tenants.
        cursor: Last `internal_id` from previous page; used only by paginated queries.
        limit: Maximum number of rows per page; used only by paginated queries.
    """

    timestamp_start: int | None
    timestamp_end: int | None
    source_app: str | None = None
    tenant_id: str | None = None
    cursor: int | None = None
    limit: int = POSTGRES_DEFAULT_LIMIT


@dataclass(frozen=True)
class QueryRoute:
    """Bind a named query to its executor and request capabilities.
    Attributes:
        paginated: Whether the request accepts pagination fields.
        execute: Executor accepting validated parameters.
    """

    paginated: bool
    execute: Callable[[QueryParams], dict[str, Any]]


class RequestValidationError(Exception):
    """Reject a request with a prebuilt error response."""

    def __init__(self, error_response: dict[str, Any]) -> None:
        super().__init__("Request validation failed.")
        self.error_response = error_response


class HandlerNamedQuery:
    """Handle predefined named queries for a specific topic."""

    def __init__(
        self,
        topics: dict[str, dict[str, Any]],
        reader_postgres: ReaderPostgres,
    ) -> None:
        self.topics: dict[str, dict[str, Any]] = topics
        self.reader_postgres: ReaderPostgres = reader_postgres
        self._query_routes: dict[str, QueryRoute] = {
            "runs_jobs_detail": QueryRoute(paginated=True, execute=self._handle_jobs_detail_query),
            "runs_jobs_detail_aggregation": QueryRoute(paginated=False, execute=self._handle_aggregation_query),
            "runs_jobs_detail_breakdowns": QueryRoute(paginated=False, execute=self._handle_breakdown_query),
        }

    def handle_request(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle POST /stats/{topic_name}/query/{query_name} requests.
        Args:
            event: API Gateway proxy event.
        Returns:
            API Gateway response dict.
        """
        topic_name, topic_error = resolve_request_topic(event)
        if topic_error is not None:
            return topic_error

        path_params = event.get("pathParameters") or {}
        query_name = (path_params.get("query_name") or "").lower()

        route = self._resolve_route(topic_name, query_name)
        if not isinstance(route, QueryRoute):
            return route

        try:
            params = self._validate_event_body(event.get("body"), paginated=route.paginated)
        except RequestValidationError as exc:
            return exc.error_response

        try:
            return route.execute(params)
        except QueryConfigurationError:
            logger.exception("Internal configuration error.", extra={"query_name": query_name})
            return build_error_response(
                500, "configuration", "Internal configuration error. Please contact the service owners."
            )
        except RuntimeError:
            logger.exception("Named query failed.", extra={"query_name": query_name})
            return build_error_response(500, "database", "Named query failed.")

    def _handle_jobs_detail_query(self, params: QueryParams) -> dict[str, Any]:
        """Read and format the paginated jobs-detail query."""
        rows, pagination = self.reader_postgres.read_jobs_detail(
            timestamp_start=params.timestamp_start,
            timestamp_end=params.timestamp_end,
            cursor=params.cursor,
            limit=params.limit,
            source_app=params.source_app,
            tenant_id=params.tenant_id,
        )
        return build_success_response(rows, pagination)

    def _handle_aggregation_query(self, params: QueryParams) -> dict[str, Any]:
        """Read and format the window-wide aggregation query."""
        result = self.reader_postgres.read_aggregations(
            timestamp_start=params.timestamp_start,
            timestamp_end=params.timestamp_end,
            source_app=params.source_app,
            tenant_id=params.tenant_id,
        )
        return build_aggregations_response(asdict(result))

    def _handle_breakdown_query(self, params: QueryParams) -> dict[str, Any]:
        """Read and format the window-wide breakdown query."""
        result = self.reader_postgres.read_breakdowns(
            timestamp_start=params.timestamp_start,
            timestamp_end=params.timestamp_end,
            source_app=params.source_app,
            tenant_id=params.tenant_id,
        )
        return build_breakdowns_response(asdict(result))

    def _resolve_route(self, topic_name: str, query_name: str) -> QueryRoute | dict[str, Any]:
        """Validate the path parameters and resolve an explicitly exposed route.
        Args:
            topic_name: The lower-cased `topic_name` path parameter.
            query_name: The lower-cased `query_name` path parameter.
        Returns:
            The route, or an `error_response` dict if validation fails.
        """
        if topic_name not in self.topics:
            logger.warning("Request rejected: unknown topic.", extra={"known_topics": sorted(self.topics)})
            return build_error_response(404, "topic", f"Topic '{topic_name}' not found.")

        if topic_name not in SUPPORTED_STATS_TOPICS:
            logger.warning("Request rejected: topic is not supported for stats.")
            return build_error_response(400, "validation", f"Topic '{topic_name}' is not supported.")

        if not query_name:
            logger.warning("Request rejected: path parameter 'query_name' is missing.")
            return build_error_response(400, "validation", "Missing path parameter 'query_name'.")

        route = self._query_routes.get(query_name)
        if route is None:
            logger.warning("Request rejected: query is not supported.", extra={"query_name": query_name})
            return build_error_response(400, "validation", f"Query '{query_name}' is not supported.")

        return route

    @staticmethod
    def _parse_json_object(body: str | None) -> dict[str, Any]:
        """Parse the request body as a JSON object.
        Args:
            body: The raw request body (JSON string) from the API Gateway event, or `None`.
        Returns:
            The parsed JSON object.
        Raises:
            RequestValidationError: If the body is not valid JSON or not a JSON object.
        """
        try:
            parsed_body = json.loads(body or "{}")
        except (json.JSONDecodeError, TypeError) as exc:
            logger.warning("Request rejected: request body is not valid JSON.")
            raise RequestValidationError(
                build_error_response(400, "validation", "Request body must be valid JSON.")
            ) from exc

        if not isinstance(parsed_body, dict):
            logger.warning("Request rejected: request body is not a JSON object.")
            raise RequestValidationError(build_error_response(400, "validation", "Request body must be a JSON object."))

        return parsed_body

    @staticmethod
    def _is_int(value: Any) -> bool:
        """Return whether `value` is an integer, excluding booleans."""
        return isinstance(value, int) and not isinstance(value, bool)

    @staticmethod
    def _validate_optional_int(parsed_body: dict[str, Any], field_name: str) -> None:
        """Reject a present, non-null field that is not an integer."""
        value = parsed_body.get(field_name)
        if value is not None and not HandlerNamedQuery._is_int(value):
            logger.warning("Request rejected: field must be an integer.", extra={"field": field_name})
            raise RequestValidationError(
                build_error_response(400, "validation", f"Field '{field_name}' must be an integer.")
            )

    @staticmethod
    def _validate_window_and_filters(parsed_body: dict[str, Any]) -> None:
        """Validate timestamps, their order, and string filters shared by all named queries."""
        for field_name in ("timestamp_start", "timestamp_end"):
            HandlerNamedQuery._validate_optional_int(parsed_body, field_name)

        HandlerNamedQuery._validate_timestamp_order(
            parsed_body.get("timestamp_start"), parsed_body.get("timestamp_end")
        )
        HandlerNamedQuery._validate_filters(parsed_body)

    @staticmethod
    def _validate_event_body(body: str | None, paginated: bool) -> QueryParams:
        """Parse and validate the request body once.
        Args:
            body: The raw request body (JSON string) from the API Gateway event, or `None`.
            paginated: Whether the request accepts pagination fields.
        Returns:
            Validated `QueryParams`.
        Raises:
            RequestValidationError: If the body is invalid; carries the `error_response` dict.
        """
        parsed_body = HandlerNamedQuery._parse_json_object(body)
        HandlerNamedQuery._validate_window_and_filters(parsed_body)
        HandlerNamedQuery._validate_pagination(parsed_body, paginated=paginated)

        return QueryParams(
            timestamp_start=parsed_body.get("timestamp_start"),
            timestamp_end=parsed_body.get("timestamp_end"),
            source_app=parsed_body.get("source_app"),
            tenant_id=parsed_body.get("tenant_id"),
            cursor=parsed_body.get("cursor"),
            limit=parsed_body.get("limit", POSTGRES_DEFAULT_LIMIT),
        )

    @staticmethod
    def _validate_pagination(parsed_body: dict[str, Any], paginated: bool) -> None:
        """Validate cursor and limit, or reject pagination keys when disabled."""
        if not paginated:
            unsupported_fields = [field_name for field_name in ("cursor", "limit") if field_name in parsed_body]
            if unsupported_fields:
                logger.warning(
                    "Request rejected: pagination fields are not supported for this query.",
                    extra={"unsupported_fields": unsupported_fields},
                )
                raise RequestValidationError(
                    build_error_response(
                        400,
                        "validation",
                        f"Field(s) {', '.join(unsupported_fields)} are not supported for this query.",
                    )
                )
            return

        HandlerNamedQuery._validate_optional_int(parsed_body, "cursor")

        limit = parsed_body.get("limit", POSTGRES_DEFAULT_LIMIT)
        if not HandlerNamedQuery._is_int(limit) or limit < 1:
            logger.warning("Request rejected: field 'limit' is not a positive integer.")
            raise RequestValidationError(
                build_error_response(400, "validation", "Field 'limit' must be a positive integer.")
            )

    @staticmethod
    def _validate_filters(parsed_body: dict[str, Any]) -> None:
        """Reject non-string, non-null named-query filters."""
        for field_name in ("source_app", "tenant_id"):
            value = parsed_body.get(field_name)
            if value is not None and not isinstance(value, str):
                logger.warning(
                    "Request rejected: query filter must be a string or null.",
                    extra={"field": field_name},
                )
                raise RequestValidationError(
                    build_error_response(400, "validation", f"Field '{field_name}' must be a string or null.")
                )

    @staticmethod
    def _validate_timestamp_order(timestamp_start: int | None, timestamp_end: int | None) -> None:
        """Reject reversed windows when both timestamp bounds are supplied."""
        if timestamp_start is not None and timestamp_end is not None and timestamp_start > timestamp_end:
            logger.warning(
                "Request rejected: timestamp_start exceeds timestamp_end.",
                extra={"timestamp_start": timestamp_start, "timestamp_end": timestamp_end},
            )
            raise RequestValidationError(
                build_error_response(
                    400, "validation", "Field 'timestamp_start' must be less than or equal to 'timestamp_end'."
                )
            )
