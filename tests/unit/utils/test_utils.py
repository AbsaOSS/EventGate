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

import json
import logging
from typing import Any

import pytest
from pytest_mock import MockerFixture

from src.utils.constants import POSTGRES_DEFAULT_WINDOW_MS
from src.utils.observability import CORRELATION_ID_RESPONSE_HEADER, bind_request_context
from src.utils.observability import logger as powertools_logger
from src.utils.utils import (
    RequestValidationError,
    build_aggregations_response,
    build_error_response,
    dispatch_request,
    resolve_request_topic,
    resolve_request_window,
)

logger = logging.getLogger(__name__)

NOW_MS = 2_000_000_000_000


def make_event(resource="/health", method="GET", correlation_id="run-42"):
    """Build a minimal API Gateway proxy event."""
    return {
        "resource": resource,
        "httpMethod": method,
        "headers": {"X-Correlation-ID": correlation_id},
    }


@pytest.fixture(autouse=True)
def clean_logger_state():
    """`append_request_context()` mutates module level logger state; drop it after every test."""
    yield
    bind_request_context({})
    powertools_logger.set_correlation_id(None)


## build_error_response()
def test_build_error_response_structure():
    """Test that build_error_response returns correct response structure."""
    resp = build_error_response(404, "topic", "Topic not found")

    assert 404 == resp["statusCode"]
    assert "application/json" == resp["headers"]["Content-Type"]

    body = json.loads(resp["body"])
    assert body["success"] is False
    assert 404 == body["statusCode"]
    assert 1 == len(body["errors"])
    assert "topic" == body["errors"][0]["type"]
    assert "Topic not found" == body["errors"][0]["message"]


## build_aggregations_response()
def test_build_aggregations_response_structure():
    """Test that build_aggregations_response returns the distinct envelope (no data/pagination keys)."""
    resp = build_aggregations_response({"total_runs": 10})

    body = json.loads(resp["body"])
    assert body["success"] is True
    assert 200 == body["statusCode"]
    assert {"total_runs": 10} == body["aggregations"]
    assert "data" not in body


@pytest.mark.parametrize(
    "timestamp_start, timestamp_end, expected_window, clock_calls",
    [
        (None, None, (NOW_MS - POSTGRES_DEFAULT_WINDOW_MS, NOW_MS), 1),
        (0, None, (0, NOW_MS), 1),
        (
            None,
            NOW_MS - POSTGRES_DEFAULT_WINDOW_MS,
            (NOW_MS - POSTGRES_DEFAULT_WINDOW_MS, NOW_MS - POSTGRES_DEFAULT_WINDOW_MS),
            1,
        ),
        (0, 1000, (0, 1000), 0),
    ],
)
def test_resolve_request_window_defaults_missing_bounds(
    mocker: MockerFixture,
    timestamp_start: int | None,
    timestamp_end: int | None,
    expected_window: tuple[int, int],
    clock_calls: int,
) -> None:
    """Default only missing bounds from a single clock sample."""
    clock = mocker.patch("src.utils.utils.time.time", return_value=NOW_MS / 1000)

    assert expected_window == resolve_request_window(timestamp_start, timestamp_end)
    assert clock_calls == clock.call_count


def test_resolve_request_window_accepts_equal_zero_bounds() -> None:
    """Accept an inclusive window with equal bounds at the epoch."""
    assert (0, 0) == resolve_request_window(0, 0)


@pytest.mark.parametrize(
    "timestamp_start, timestamp_end, invalid_field",
    [
        (True, 1000, "timestamp_start"),
        (0, False, "timestamp_end"),
        ("0", 1000, "timestamp_start"),
        (0, 1000.0, "timestamp_end"),
        ([], 1000, "timestamp_start"),
    ],
)
def test_resolve_request_window_rejects_invalid_types(
    caplog: pytest.LogCaptureFixture,
    timestamp_start: Any,
    timestamp_end: Any,
    invalid_field: str,
) -> None:
    """Reject noninteger bounds with one field-specific validation warning."""
    with caplog.at_level(logging.WARNING, logger="src.utils.utils"):
        with pytest.raises(RequestValidationError) as exc_info:
            resolve_request_window(timestamp_start, timestamp_end)

    response = exc_info.value.error_response
    assert 400 == response["statusCode"]
    assert {
        "success": False,
        "statusCode": 400,
        "errors": [{"type": "validation", "message": f"Field '{invalid_field}' must be an integer (epoch ms)."}],
    } == json.loads(response["body"])
    assert ["Request rejected: timestamp field must be an integer."] == [
        record.getMessage() for record in caplog.records
    ]
    assert invalid_field == caplog.records[0].field


@pytest.mark.parametrize(
    "timestamp_start, timestamp_end, expected_window",
    [
        (2000, 1000, (2000, 1000)),
        (
            None,
            NOW_MS - POSTGRES_DEFAULT_WINDOW_MS - 1,
            (NOW_MS - POSTGRES_DEFAULT_WINDOW_MS, NOW_MS - POSTGRES_DEFAULT_WINDOW_MS - 1),
        ),
        (NOW_MS + 1, None, (NOW_MS + 1, NOW_MS)),
    ],
)
def test_resolve_request_window_rejects_reversed_resolved_bounds(
    mocker: MockerFixture,
    caplog: pytest.LogCaptureFixture,
    timestamp_start: int | None,
    timestamp_end: int | None,
    expected_window: tuple[int, int],
) -> None:
    """Reject a reversed window after applying any missing-bound defaults."""
    mocker.patch("src.utils.utils.time.time", return_value=NOW_MS / 1000)

    with caplog.at_level(logging.WARNING, logger="src.utils.utils"):
        with pytest.raises(RequestValidationError) as exc_info:
            resolve_request_window(timestamp_start, timestamp_end)

    response = exc_info.value.error_response
    assert 400 == response["statusCode"]
    assert {
        "success": False,
        "statusCode": 400,
        "errors": [
            {
                "type": "validation",
                "message": "Field 'timestamp_start' must be less than or equal to 'timestamp_end'.",
            }
        ],
    } == json.loads(response["body"])
    assert ["Request rejected: timestamp_start exceeds timestamp_end."] == [
        record.getMessage() for record in caplog.records
    ]
    assert expected_window == (caplog.records[0].timestamp_start, caplog.records[0].timestamp_end)


## resolve_request_topic()
def test_resolve_request_topic_normalizes_and_binds_the_topic(caplog):
    caplog.set_level(logging.INFO)

    topic_name, error = resolve_request_topic({"pathParameters": {"topic_name": "Public.CPS.ZA.Test"}})

    assert "public.cps.za.test" == topic_name
    assert error is None

    logger.info("Probe.")
    payload = json.loads(powertools_logger.registered_formatter.format(caplog.records[-1]))
    assert "public.cps.za.test" == payload["topic"]


@pytest.mark.parametrize(
    "event", [{}, {"pathParameters": None}, {"pathParameters": {}}, {"pathParameters": {"topic_name": ""}}]
)
def test_resolve_request_topic_rejects_a_missing_path_parameter(caplog, event):
    caplog.set_level(logging.WARNING)

    topic_name, error = resolve_request_topic(event)

    assert "" == topic_name
    assert error is not None
    assert 400 == error["statusCode"]
    assert "validation" == json.loads(error["body"])["errors"][0]["type"]
    assert any(
        record.message == "Request rejected: path parameter 'topic_name' is missing." for record in caplog.records
    )


## dispatch_request()
def test_dispatch_request_routes_and_stamps_the_correlation_id():
    route_map = {"/health": lambda _: {"statusCode": 200, "headers": {"Content-Type": "application/json"}}}

    resp = dispatch_request(make_event(), route_map, logger)

    assert 200 == resp["statusCode"]
    assert "run-42" == resp["headers"][CORRELATION_ID_RESPONSE_HEADER]


def test_dispatch_request_overwrites_a_handler_supplied_correlation_id():
    """The id bound to the request wins over one a handler put on its own response."""
    route_map = {"/health": lambda _: {"statusCode": 200, "headers": {CORRELATION_ID_RESPONSE_HEADER: "stale-id"}}}

    resp = dispatch_request(make_event(), route_map, logger)

    assert "run-42" == resp["headers"][CORRELATION_ID_RESPONSE_HEADER]


def test_dispatch_request_logs_the_request_outcome(caplog):
    caplog.set_level(logging.INFO)
    route_map = {"/health": lambda _: {"statusCode": 503, "headers": {}}}

    dispatch_request(make_event(), route_map, logger)

    completed = [record for record in caplog.records if record.message == "Request completed."]
    assert 1 == len(completed)
    assert 503 == completed[0].status_code
    assert completed[0].duration_ms >= 0


def test_dispatch_request_warns_on_unknown_route(caplog):
    caplog.set_level(logging.WARNING)

    resp = dispatch_request(make_event(resource="/unknown"), {}, logger)

    assert 404 == resp["statusCode"]
    assert any(record.message == "No route matched the requested resource." for record in caplog.records)


@pytest.mark.parametrize("error", [RuntimeError("boom"), OSError("connection reset"), IndexError("out of range")])
def test_dispatch_request_converts_any_handler_error_into_a_logged_500(caplog, error):
    caplog.set_level(logging.ERROR)

    def failing_route(_event):
        raise error

    resp = dispatch_request(make_event(), {"/health": failing_route}, logger)

    assert 500 == resp["statusCode"]
    assert "internal" == json.loads(resp["body"])["errors"][0]["type"]
    assert "run-42" == resp["headers"][CORRELATION_ID_RESPONSE_HEADER]
    assert any(record.message == "Unhandled error while processing the request." for record in caplog.records)


def test_dispatch_request_does_not_swallow_system_exit():
    route_map = {"/terminate": lambda _: (_ for _ in ()).throw(SystemExit("TERMINATING"))}

    with pytest.raises(SystemExit):
        dispatch_request(make_event(resource="/terminate"), route_map, logger)
