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


import json
import logging
from typing import Any
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from src.handlers.handler_stats import HandlerStats
from src.utils.constants import POSTGRES_DEFAULT_WINDOW_MS

NOW_MS = 2_000_000_000_000


@pytest.fixture
def mock_reader() -> MagicMock:
    """Mock ReaderPostgres."""
    mock = MagicMock()
    mock.read_stats.return_value = (
        [{"event_id": "ev1", "internal_id": 1, "status": "succeeded", "run_status": "succeeded"}],
        {"cursor": None, "has_more": False, "limit": 50},
    )
    return mock


@pytest.fixture
def handler(
    topics: dict[str, dict[str, Any]],
    mock_reader: MagicMock,
    mocker: MockerFixture,
) -> HandlerStats:
    """Create HandlerStats with mocked dependencies."""
    mocker.patch("src.readers.reader_postgres.time.time", return_value=NOW_MS / 1000)
    return HandlerStats(
        topics=topics,
        reader_postgres=mock_reader,
    )


def _make_event(
    topic: str = "public.cps.za.runs",
    body: Any = None,
    headers: Any = None,
) -> dict[str, Any]:
    """Build an API Gateway-style proxy event for stats."""
    if body is None:
        body = {}
    return {
        "resource": "/stats/{topic_name}",
        "httpMethod": "POST",
        "headers": headers or {},
        "body": json.dumps(body) if isinstance(body, dict) else body,
        "pathParameters": {"topic_name": topic},
    }


class TestHandlerStatsSuccess:
    """Tests for successful stats queries."""

    def test_returns_200_with_data(self, handler: HandlerStats, mock_reader: MagicMock) -> None:
        """Test successful query returns 200 with data and pagination."""
        response = handler.handle_request(_make_event())

        assert 200 == response["statusCode"]
        body = json.loads(response["body"])
        assert True is body["success"]
        assert "data" in body
        assert "pagination" in body
        assert 1 == len(body["data"])
        assert "ev1" == body["data"][0]["event_id"]
        params = mock_reader.read_stats.call_args.kwargs
        assert (NOW_MS - POSTGRES_DEFAULT_WINDOW_MS, NOW_MS) == (
            params["timestamp_start"],
            params["timestamp_end"],
        )

    def test_passes_timestamps_to_reader(self, handler: HandlerStats, mock_reader: MagicMock) -> None:
        """Test that timestamp fields from body are forwarded to reader."""
        event = _make_event(body={"timestamp_start": 1000, "timestamp_end": 2000, "limit": 25})

        handler.handle_request(event)

        call_kwargs = mock_reader.read_stats.call_args.kwargs
        assert 1000 == call_kwargs["timestamp_start"]
        assert 2000 == call_kwargs["timestamp_end"]
        assert 25 == call_kwargs["limit"]

    def test_passes_cursor_to_reader(self, handler: HandlerStats, mock_reader: MagicMock) -> None:
        """Test that cursor from body is forwarded to reader."""
        event = _make_event(body={"cursor": 42})

        handler.handle_request(event)

        call_kwargs = mock_reader.read_stats.call_args.kwargs
        assert 42 == call_kwargs["cursor"]

    @pytest.mark.parametrize(
        "body, expected_window",
        [
            (
                {"timestamp_start": None, "timestamp_end": None},
                (NOW_MS - POSTGRES_DEFAULT_WINDOW_MS, NOW_MS),
            ),
            (
                {"timestamp_end": NOW_MS - POSTGRES_DEFAULT_WINDOW_MS},
                (NOW_MS - POSTGRES_DEFAULT_WINDOW_MS, NOW_MS - POSTGRES_DEFAULT_WINDOW_MS),
            ),
            ({"timestamp_start": 0, "timestamp_end": 0}, (0, 0)),
        ],
    )
    def test_resolved_window_is_forwarded(
        self,
        handler: HandlerStats,
        mock_reader: MagicMock,
        body: dict[str, int | None],
        expected_window: tuple[int, int],
    ) -> None:
        """Forward accepted resolved bounds, including equality, null defaults, and zero."""
        response = handler.handle_request(_make_event(body=body))

        assert 200 == response["statusCode"]
        params = mock_reader.read_stats.call_args.kwargs
        assert expected_window == (params["timestamp_start"], params["timestamp_end"])


class TestHandlerStatsValidation:
    """Tests for request validation."""

    @pytest.mark.parametrize(
        "body",
        [
            {"timestamp_start": 2000, "timestamp_end": 1000},
            {"timestamp_end": NOW_MS - POSTGRES_DEFAULT_WINDOW_MS - 1},
            {"timestamp_start": NOW_MS + 1},
        ],
    )
    def test_reversed_window_is_rejected_before_reading(
        self,
        handler: HandlerStats,
        mock_reader: MagicMock,
        caplog: pytest.LogCaptureFixture,
        body: dict[str, int],
    ) -> None:
        """Reject reversed explicit or defaulted bounds with one warning and no reader call."""
        with caplog.at_level(logging.WARNING, logger="src.utils.utils"):
            response = handler.handle_request(_make_event(body=body))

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
        assert [] == mock_reader.mock_calls
        assert ["Request rejected: timestamp_start exceeds timestamp_end."] == [
            record.getMessage() for record in caplog.records
        ]
        assert body.get("timestamp_start", NOW_MS - POSTGRES_DEFAULT_WINDOW_MS) == caplog.records[0].timestamp_start
        assert body.get("timestamp_end", NOW_MS) == caplog.records[0].timestamp_end

    def test_unknown_topic_returns_404(self, handler: HandlerStats) -> None:
        """Test that unknown topic returns 404."""
        response = handler.handle_request(_make_event(topic="nonexistent.topic"))

        assert 404 == response["statusCode"]

    def test_missing_path_parameter_returns_400(self, handler: HandlerStats) -> None:
        """Test that missing topic_name path parameter returns 400."""
        event = _make_event()
        event["pathParameters"] = {}

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert "topic_name" in body["errors"][0]["message"]

    def test_missing_path_parameters_returns_400(self, handler: HandlerStats) -> None:
        """Test that missing pathParameters dict returns 400."""
        event = _make_event()
        event["pathParameters"] = None

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]

    def test_unsupported_topic_returns_400(self, handler: HandlerStats) -> None:
        """Test that a known but unsupported topic returns 400."""
        response = handler.handle_request(_make_event(topic="public.cps.za.test"))

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert "only supported" in body["errors"][0]["message"]

    def test_invalid_json_body_returns_400(self, handler: HandlerStats) -> None:
        """Test that non-JSON body returns 400."""
        event = _make_event()
        event["body"] = "not json"

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]

    def test_non_dict_json_body_returns_400(self, handler: HandlerStats) -> None:
        """Test that a JSON array body returns 400."""
        event = _make_event()
        event["body"] = "[1, 2, 3]"

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert "JSON object" in body["errors"][0]["message"]

    def test_invalid_timestamp_start_returns_400(self, handler: HandlerStats) -> None:
        """Test that non-integer timestamp_start returns 400."""
        response = handler.handle_request(_make_event(body={"timestamp_start": "bad"}))

        assert 400 == response["statusCode"]

    def test_invalid_timestamp_end_returns_400(self, handler: HandlerStats) -> None:
        """Test that non-integer timestamp_end returns 400."""
        response = handler.handle_request(_make_event(body={"timestamp_end": "bad"}))

        assert 400 == response["statusCode"]

    def test_invalid_cursor_returns_400(self, handler: HandlerStats) -> None:
        """Test that non-integer cursor returns 400."""
        response = handler.handle_request(_make_event(body={"cursor": "not-an-int"}))

        assert 400 == response["statusCode"]

    def test_invalid_limit_returns_400(self, handler: HandlerStats) -> None:
        """Test that non-positive limit returns 400."""
        response = handler.handle_request(_make_event(body={"limit": -5}))

        assert 400 == response["statusCode"]

    def test_boolean_timestamp_start_returns_400(self, handler: HandlerStats) -> None:
        """Test that boolean timestamp_start is rejected."""
        response = handler.handle_request(_make_event(body={"timestamp_start": True}))

        assert 400 == response["statusCode"]

    def test_boolean_cursor_returns_400(self, handler: HandlerStats) -> None:
        """Test that boolean cursor is rejected."""
        response = handler.handle_request(_make_event(body={"cursor": False}))

        assert 400 == response["statusCode"]

    def test_boolean_limit_returns_400(self, handler: HandlerStats) -> None:
        """Test that boolean limit is rejected."""
        response = handler.handle_request(_make_event(body={"limit": True}))

        assert 400 == response["statusCode"]


class TestHandlerStatsErrors:
    """Tests for error handling."""

    def test_database_error_returns_500(self, handler: HandlerStats, mock_reader: MagicMock) -> None:
        """Test that database RuntimeError returns 500."""
        mock_reader.read_stats.side_effect = RuntimeError("Database query failed")

        response = handler.handle_request(_make_event())

        assert 500 == response["statusCode"]
        body = json.loads(response["body"])
        assert False is body["success"]
        assert "database" == body["errors"][0]["type"]
        assert "Stats query failed." == body["errors"][0]["message"]
