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
from dataclasses import asdict, dataclass
from typing import Any, Literal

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

type NonPaginatedFamily = Literal["aggregation", "breakdown"]


@dataclass(frozen=True)
class JobsDetailQueryParams:
    """Validated query parameters ready to pass to `read_jobs_detail`.
    Attributes:
        timestamp_start: Start of time window in epoch milliseconds, or `None` for the default.
        timestamp_end: End of time window in epoch milliseconds, or `None` for the default.
        cursor: Last `internal_id` from previous page, or `None` for the first page.
        limit: Maximum number of rows per page.
        source_app: Exact source application filter, or `None` for all applications.
        tenant_id: Exact raw tenant identifier filter, or `None` for all tenants.
    """

    timestamp_start: int | None
    timestamp_end: int | None
    cursor: int | None
    limit: int
    source_app: str | None = None
    tenant_id: str | None = None


@dataclass(frozen=True)
class NonPaginatedQueryParams:
    """Validated window/filter parameters for aggregation and breakdown queries.
    Attributes:
        timestamp_start: Start of time window in epoch milliseconds.
        timestamp_end: End of time window in epoch milliseconds.
        source_app: Exact source application filter, or `None` for all applications.
        tenant_id: Exact raw tenant identifier filter, or `None` for all tenants.
    """

    timestamp_start: int | None
    timestamp_end: int | None
    source_app: str | None = None
    tenant_id: str | None = None


class HandlerNamedQuery:
    """Handle predefined named queries for a specific topic."""

    def __init__(
        self,
        topics: dict[str, dict[str, Any]],
        reader_postgres: ReaderPostgres,
    ) -> None:
        self.topics = topics
        self.reader_postgres = reader_postgres
        self._query_routes = {
            "runs_jobs_detail": self._handle_jobs_detail_query,
            "runs_jobs_detail_aggregation": self._handle_aggregation_query,
            "runs_jobs_detail_breakdowns": self._handle_breakdown_query,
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
        query_name = path_params.get("query_name", "").lower()

        if error_response := self._validate_event_path_params(topic_name, query_name):
            return error_response

        route = self._query_routes.get(query_name)
        if route is None:
            logger.warning("Request rejected: query is not supported.", extra={"query_name": query_name})
            return build_error_response(400, "validation", f"Query '{query_name}' is not supported.")

        try:
            return route(event.get("body"), query_name)
        except QueryConfigurationError:
            logger.exception("Internal configuration error.", extra={"query_name": query_name})
            return build_error_response(
                500, "configuration", "Internal configuration error. Please contact the service owners."
            )

    def _handle_jobs_detail_query(self, body: str | None, query_name: str) -> dict[str, Any]:
        """Handle the paginated jobs-detail query.
        Args:
            body: The raw request body (JSON string) from the API Gateway event.
            query_name: The lower-cased, already-validated `query_name` path parameter.
        Returns:
            API Gateway response dict.
        """
        body_params = self._validate_jobs_detail_event_body(body)
        if not isinstance(body_params, JobsDetailQueryParams):
            return body_params

        try:
            rows, pagination = self.reader_postgres.read_jobs_detail(
                timestamp_start=body_params.timestamp_start,
                timestamp_end=body_params.timestamp_end,
                cursor=body_params.cursor,
                limit=body_params.limit,
                source_app=body_params.source_app,
                tenant_id=body_params.tenant_id,
            )
        except QueryConfigurationError:
            raise
        except RuntimeError:
            logger.exception("Named query failed.", extra={"query_name": query_name, "query_family": "jobs_detail"})
            return build_error_response(500, "database", "Named query failed.")

        return build_success_response(rows, pagination)

    def _handle_aggregation_query(self, body: str | None, query_name: str) -> dict[str, Any]:
        """Dispatch the aggregation route to the shared non-paginated handler."""
        return self._handle_non_paginated_query(body, query_name, "aggregation")

    def _handle_breakdown_query(self, body: str | None, query_name: str) -> dict[str, Any]:
        """Dispatch the breakdown route to the shared non-paginated handler."""
        return self._handle_non_paginated_query(body, query_name, "breakdown")

    def _handle_non_paginated_query(
        self, body: str | None, query_name: str, family: NonPaginatedFamily
    ) -> dict[str, Any]:
        """Handle a window-wide aggregation or breakdown query.
        Args:
            body: The raw request body (JSON string) from the API Gateway event.
            query_name: The lower-cased, already-validated `query_name` path parameter.
            family: The non-paginated response family.
        Returns:
            API Gateway response dict.
        """
        body_params = self._validate_non_paginated_event_body(body, family)
        if not isinstance(body_params, NonPaginatedQueryParams):
            return body_params

        read, build_response = (
            (self.reader_postgres.read_breakdowns, build_breakdowns_response)
            if family == "breakdown"
            else (self.reader_postgres.read_aggregations, build_aggregations_response)
        )
        try:
            result = read(
                timestamp_start=body_params.timestamp_start,
                timestamp_end=body_params.timestamp_end,
                source_app=body_params.source_app,
                tenant_id=body_params.tenant_id,
            )
        except QueryConfigurationError:
            raise
        except RuntimeError:
            logger.exception("Non-paginated query failed.", extra={"query_name": query_name, "query_family": family})
            return build_error_response(500, "database", f"{family.capitalize()} query failed.")

        return build_response(asdict(result))

    def _validate_event_path_params(self, topic_name: str, query_name: str) -> dict[str, Any] | None:
        """Validate the `topic_name`/`query_name` path parameters.
        Args:
            topic_name: The lower-cased `topic_name` path parameter.
            query_name: The lower-cased `query_name` path parameter.
        Returns:
            An `error_response` dict if validation fails, or `None` if valid.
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

        return None

    @staticmethod
    def _parse_json_object(body: str | None) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """Parse the request body as a JSON object.
        Args:
            body: The raw request body (JSON string) from the API Gateway event, or `None`.
        Returns:
            Tuple of (parsed_body, error_response); exactly one of them is `None`.
        """
        try:
            parsed_body = json.loads(body or "{}")
        except (json.JSONDecodeError, TypeError):
            logger.warning("Request rejected: request body is not valid JSON.")
            return None, build_error_response(400, "validation", "Request body must be valid JSON.")

        if not isinstance(parsed_body, dict):
            logger.warning("Request rejected: request body is not a JSON object.")
            return None, build_error_response(400, "validation", "Request body must be a JSON object.")

        return parsed_body, None

    @staticmethod
    def _validate_window_and_filters(parsed_body: dict[str, Any], int_fields: tuple[str, ...]) -> dict[str, Any] | None:
        """Validate integer fields, timestamp order, and string filters shared by all named queries."""
        for field_name in int_fields:
            value = parsed_body.get(field_name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
                logger.warning("Request rejected: field must be an integer.", extra={"field": field_name})
                return build_error_response(400, "validation", f"Field '{field_name}' must be an integer.")

        if error_response := HandlerNamedQuery._validate_timestamp_order(
            parsed_body.get("timestamp_start"), parsed_body.get("timestamp_end")
        ):
            return error_response

        return HandlerNamedQuery._validate_filters(parsed_body)

    @staticmethod
    def _validate_jobs_detail_event_body(body: str | None) -> JobsDetailQueryParams | dict[str, Any]:
        """Parse and validate the request body.
        Args:
            body: The raw request body (JSON string) from the API Gateway event, or `None`.
        Returns:
            The parsed_body `JobsDetailQueryParams`, or an `error_response` dict if validation fails.
        """
        parsed_body, error_response = HandlerNamedQuery._parse_json_object(body)
        if parsed_body is None:
            return error_response or {}

        if error_response := HandlerNamedQuery._validate_window_and_filters(
            parsed_body, ("timestamp_start", "timestamp_end", "cursor")
        ):
            return error_response

        limit: Any = parsed_body.get("limit", POSTGRES_DEFAULT_LIMIT)
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            logger.warning("Request rejected: field 'limit' is not a positive integer.")
            return build_error_response(400, "validation", "Field 'limit' must be a positive integer.")

        return JobsDetailQueryParams(
            timestamp_start=parsed_body.get("timestamp_start"),
            timestamp_end=parsed_body.get("timestamp_end"),
            cursor=parsed_body.get("cursor"),
            limit=limit,
            source_app=parsed_body.get("source_app"),
            tenant_id=parsed_body.get("tenant_id"),
        )

    @staticmethod
    def _validate_non_paginated_event_body(
        body: str | None, family: NonPaginatedFamily
    ) -> NonPaginatedQueryParams | dict[str, Any]:
        """Parse and validate the request body for a non-paginated named query.
        Args:
            body: The raw request body (JSON string) from the API Gateway event.
            family: The discovered non-paginated query family.
        Returns:
            The parsed_body `NonPaginatedQueryParams`, or an `error_response` dict if validation fails.
        """
        parsed_body, error_response = HandlerNamedQuery._parse_json_object(body)
        if parsed_body is None:
            return error_response or {}

        unsupported_fields = [field_name for field_name in ("cursor", "limit") if field_name in parsed_body]
        if unsupported_fields:
            logger.warning(
                "Request rejected: pagination fields are not supported for this query family.",
                extra={"unsupported_fields": unsupported_fields, "query_family": family},
            )
            return build_error_response(
                400,
                "validation",
                f"Field(s) {', '.join(unsupported_fields)} are not supported for {family} queries.",
            )

        if error_response := HandlerNamedQuery._validate_window_and_filters(
            parsed_body, ("timestamp_start", "timestamp_end")
        ):
            return error_response

        return NonPaginatedQueryParams(
            timestamp_start=parsed_body.get("timestamp_start"),
            timestamp_end=parsed_body.get("timestamp_end"),
            source_app=parsed_body.get("source_app"),
            tenant_id=parsed_body.get("tenant_id"),
        )

    @staticmethod
    def _validate_filters(parsed_body: dict[str, Any]) -> dict[str, Any] | None:
        """Reject non-string, non-null named-query filters."""
        for field_name in ("source_app", "tenant_id"):
            value = parsed_body.get(field_name)
            if value is not None and not isinstance(value, str):
                logger.warning(
                    "Request rejected: query filter must be a string or null.",
                    extra={"field": field_name},
                )
                return build_error_response(400, "validation", f"Field '{field_name}' must be a string or null.")
        return None

    @staticmethod
    def _validate_timestamp_order(timestamp_start: int | None, timestamp_end: int | None) -> dict[str, Any] | None:
        """Reject reversed windows when both timestamp bounds are supplied."""
        if timestamp_start is not None and timestamp_end is not None and timestamp_start > timestamp_end:
            logger.warning(
                "Request rejected: timestamp_start exceeds timestamp_end.",
                extra={"timestamp_start": timestamp_start, "timestamp_end": timestamp_end},
            )
            return build_error_response(
                400, "validation", "Field 'timestamp_start' must be less than or equal to 'timestamp_end'."
            )
        return None
