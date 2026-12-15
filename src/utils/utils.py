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

"""Utility functions for the EventGate project."""

import json
import logging
import time
from collections.abc import Callable
from typing import Any, TypedDict

import boto3

from src.utils.constants import POSTGRES_DEFAULT_WINDOW_MS
from src.utils.observability import CORRELATION_ID_RESPONSE_HEADER, append_request_context, bind_request_context

logger = logging.getLogger(__name__)

type QueryRow = dict[str, Any]


class RequestValidationError(Exception):
    """Reject a request with a prebuilt error response."""

    def __init__(self, error_response: dict[str, Any]) -> None:
        super().__init__("Request validation failed.")
        self.error_response = error_response


class Pagination(TypedDict):
    """Keyset pagination metadata for a paginated query result."""

    cursor: int | None
    has_more: bool
    limit: int


def _build_json_response(status: int, payload: dict[str, Any]) -> dict[str, Any]:
    """Build a standardized API Gateway Lambda Proxy response envelope.

    Args:
        status: HTTP status code.
        payload: The JSON-serializable response body.

    Returns:
        A dictionary compatible with API Gateway Lambda Proxy integration.
    """
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(payload, default=str),
    }


def build_error_response(status: int, err_type: str, message: str) -> dict[str, Any]:
    """Build a standardized JSON error response body.

    Args:
        status: HTTP status code.
        err_type: A short error classifier (e.g. `auth`, `validation`).
        message: Human readable error description.

    Returns:
        A dictionary compatible with API Gateway Lambda Proxy integration.
    """
    return _build_json_response(
        status,
        {
            "success": False,
            "statusCode": status,
            "errors": [{"type": err_type, "message": message}],
        },
    )


def build_success_response(data: list[QueryRow], pagination: Pagination) -> dict[str, Any]:
    """Build a standardized JSON success response body for a paginated query result.

    Args:
        data: The rows returned by the query.
        pagination: Pagination metadata (e.g. `cursor`, `has_more`, `limit`).

    Returns:
        A dictionary compatible with API Gateway Lambda Proxy integration.
    """
    return _build_json_response(
        200,
        {
            "success": True,
            "statusCode": 200,
            "data": data,
            "pagination": pagination,
        },
    )


def _build_result_response(key: str, result: dict[str, Any]) -> dict[str, Any]:
    """Build a JSON success response carrying a non-paginated result under `key`."""
    return _build_json_response(200, {"success": True, "statusCode": 200, key: result})


def build_aggregations_response(aggregations: dict[str, Any]) -> dict[str, Any]:
    """Build a standardized JSON success response body for a window-wide aggregation result.

    Args:
        aggregations: The aggregation result, already converted to a plain dict.

    Returns:
        A dictionary compatible with API Gateway Lambda Proxy integration.
    """
    return _build_result_response("aggregations", aggregations)


def build_breakdowns_response(breakdowns: dict[str, Any]) -> dict[str, Any]:
    """Build a standardized JSON success response body for a window-wide breakdown result.

    Args:
        breakdowns: The breakdown result, already converted to a plain dict.

    Returns:
        A dictionary compatible with API Gateway Lambda Proxy integration.
    """
    return _build_result_response("breakdowns", breakdowns)


def resolve_request_window(timestamp_start: Any, timestamp_end: Any) -> tuple[int, int]:  # noqa: ANN401
    """Validate raw request bounds and resolve an ordered time window.

    Args:
        timestamp_start: Unvalidated JSON start bound in epoch milliseconds, or `None` for *now - 7 days*.
        timestamp_end: Raw inclusive end bound in epoch milliseconds, or `None` for *now*.

    Returns:
        Ordered integer bounds, sampling the clock once only if a bound is missing.

    Raises:
        RequestValidationError: If a bound has an invalid type or the resolved start exceeds the end;
            carries a 400 response.
    """
    for field_name, value in (("timestamp_start", timestamp_start), ("timestamp_end", timestamp_end)):
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            logger.warning("Request rejected: timestamp field must be an integer.", extra={"field": field_name})
            raise RequestValidationError(
                build_error_response(400, "validation", f"Field '{field_name}' must be an integer (epoch ms).")
            )

    if timestamp_start is None or timestamp_end is None:
        now_ms = int(time.time() * 1000)
        if timestamp_start is None:
            timestamp_start = now_ms - POSTGRES_DEFAULT_WINDOW_MS
        if timestamp_end is None:
            timestamp_end = now_ms

    if timestamp_start > timestamp_end:
        logger.warning(
            "Request rejected: timestamp_start exceeds timestamp_end.",
            extra={"timestamp_start": timestamp_start, "timestamp_end": timestamp_end},
        )
        raise RequestValidationError(
            build_error_response(
                400, "validation", "Field 'timestamp_start' must be less than or equal to 'timestamp_end'."
            )
        )
    return timestamp_start, timestamp_end


def resolve_request_topic(event: dict[str, Any]) -> tuple[str, dict[str, Any] | None]:
    """Resolve the `topic_name` path parameter and bind it as a request scoped log key.

    Shared by every `/{...}/{topic_name}` handler so the rejection message, the status code and
    the normalization stay identical across lambdas.

    Args:
        event: API Gateway proxy event.

    Returns:
        Tuple of (topic_name, error_response). On success `topic_name` is the lowercased topic and
        `error_response` is `None`; when the path parameter is missing `topic_name` is empty and
        `error_response` holds the 400 response to return.
    """
    path_parameters = event.get("pathParameters") or {}
    raw_topic_name = path_parameters.get("topic_name")
    if not raw_topic_name:
        logger.warning("Request rejected: path parameter 'topic_name' is missing.")
        return "", build_error_response(400, "validation", "Missing path parameter 'topic_name'.")

    topic_name = str(raw_topic_name).lower()
    append_request_context(topic=topic_name)
    return topic_name, None


def with_correlation_header(response: dict[str, Any], correlation_id: str) -> dict[str, Any]:
    """Add the correlation id header to a response so callers can quote it when reporting issues.

    Args:
        response: API Gateway response dictionary.
        correlation_id: Correlation id of the current request. Ignored when empty.

    Returns:
        The response with the correlation header set.
    """
    if not correlation_id or not isinstance(response, dict):
        return response

    headers = dict(response.get("headers") or {})
    headers[CORRELATION_ID_RESPONSE_HEADER] = correlation_id
    response["headers"] = headers
    return response


def dispatch_request(
    event: dict[str, Any],
    route_map: dict[str, Callable[..., dict[str, Any]]],
    request_logger: logging.Logger,
    context: object | None = None,
) -> dict[str, Any]:
    """Dispatch an API Gateway event to the matching route handler.

    Binds the request context to the logger, logs the request outcome and stamps the response
    with the correlation id.

    Args:
        event: API Gateway proxy event.
        route_map: Mapping of resource paths to handler callables.
        request_logger: Logger instance for error reporting.
        context: AWS Lambda context object, when available.

    Returns:
        API Gateway response dictionary.
    """
    started_at = time.perf_counter()
    correlation_id = bind_request_context(event, context)
    resource = str(event.get("resource", "")).lower()

    try:
        route_function = route_map.get(resource)
        if route_function is None:
            request_logger.warning("No route matched the requested resource.")
            response = build_error_response(404, "route", "Resource not found.")
        else:
            request_logger.debug("Dispatching request to the route handler.")
            response = route_function(event)
    except Exception:
        # Boundary handler: any escaping exception must become a stable 500 with a logged cause,
        # otherwise API Gateway returns an opaque 502 and the traceback is unstructured.
        request_logger.exception("Unhandled error while processing the request.")
        response = build_error_response(500, "internal", "Unexpected server error.")

    duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
    status_code = response.get("statusCode") if isinstance(response, dict) else None
    request_logger.info("Request completed.", extra={"status_code": status_code, "duration_ms": duration_ms})

    return with_correlation_header(response, correlation_id)


def load_postgres_config(secret_name: str, secret_region: str) -> dict[str, Any]:
    """Load PostgreSQL connection config from AWS Secrets Manager.

    Args:
        secret_name: Name or ARN of the secret.
        secret_region: AWS region where the secret is stored.

    Returns:
        Parsed connection dict with keys like database, host, user, password, port.
        Returns {"database": ""} when secret_name or secret_region is empty.
    """
    if not secret_name or not secret_region:
        return {"database": ""}

    aws_secrets = boto3.Session().client(service_name="secretsmanager", region_name=secret_region)
    postgres_secret = aws_secrets.get_secret_value(SecretId=secret_name)["SecretString"]
    aws_pg_secret: dict[str, Any] = json.loads(postgres_secret)
    logger.debug("Loaded PostgreSQL config from Secrets Manager.")
    return aws_pg_secret
