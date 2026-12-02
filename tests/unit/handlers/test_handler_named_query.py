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

from aiosql.utils import SQLParseException
import pytest
from pytest_mock import MockerFixture

from src.handlers.handler_named_query import HandlerNamedQuery
from src.readers.aggregation_models import (
    AggregationsWindow,
    RunsJobsAggregations,
    RunsJobsBreakdowns,
    SourceBreakdown,
    TenantBreakdown,
)
from src.readers.reader_postgres import ReaderPostgres
from src.utils.constants import POSTGRES_DEFAULT_WINDOW_MS
from src.utils.observability import logger as powertools_logger

NOW_MS = 2_000_000_000_000


@pytest.fixture
def mock_reader() -> MagicMock:
    """Mock ReaderPostgres."""
    mock = MagicMock(spec=ReaderPostgres)
    mock.read_jobs_detail.return_value = (
        [{"event_id": "ev1", "internal_id": 1, "status": "succeeded", "run_status": "succeeded"}],
        {"cursor": None, "has_more": False, "limit": 50},
    )
    mock.read_aggregations.return_value = RunsJobsAggregations(
        window=AggregationsWindow(timestamp_start=1000, timestamp_end=2000), total_runs=1, succeeded=1
    )
    mock.read_breakdowns.return_value = RunsJobsBreakdowns(
        window=AggregationsWindow(timestamp_start=1000, timestamp_end=2000),
        by_tenant=[TenantBreakdown("Tenant", 4, 1, 2, 1, 0)],
        by_source=[SourceBreakdown("App", 4, 1, 2, 1, 0)],
    )
    return mock


@pytest.fixture
def handler(
    topics: dict[str, dict[str, Any]],
    mock_reader: MagicMock,
    mocker: MockerFixture,
) -> HandlerNamedQuery:
    """Create HandlerNamedQuery with mocked dependencies."""
    mocker.patch("src.readers.reader_postgres.time.time", return_value=NOW_MS / 1000)
    return HandlerNamedQuery(
        topics=topics,
        reader_postgres=mock_reader,
    )


def _make_event(
    topic: str = "public.cps.za.runs",
    query_name: str | None = "runs_jobs_detail",
    body: Any = None,
) -> dict[str, Any]:
    """Build an API Gateway-style proxy event for a named query."""
    if body is None:
        body = {}
    return {
        "resource": "/stats/{topic_name}/query/{query_name}",
        "httpMethod": "POST",
        "headers": {},
        "body": json.dumps(body) if isinstance(body, dict) else body,
        "pathParameters": {"topic_name": topic, "query_name": query_name},
    }


class TestHandlerNamedQuerySuccess:
    """Tests for successful named queries."""

    def test_returns_200_with_data(self, handler: HandlerNamedQuery) -> None:
        """Test an absent body returns 200 with data and pagination."""
        event = _make_event()
        del event["body"]

        response = handler.handle_request(event)

        assert 200 == response["statusCode"]
        body = json.loads(response["body"])
        assert True is body["success"]
        assert "data" in body
        assert "pagination" in body
        assert "ev1" == body["data"][0]["event_id"]

    def test_forwards_params_to_reader(self, handler: HandlerNamedQuery, mock_reader: MagicMock) -> None:
        """Test that query params are forwarded to the fixed reader operation."""
        event = _make_event(body={"timestamp_start": 1000, "timestamp_end": 2000, "cursor": 42, "limit": 25})

        handler.handle_request(event)

        mock_reader.read_jobs_detail.assert_called_once_with(
            timestamp_start=1000,
            timestamp_end=2000,
            cursor=42,
            limit=25,
            source_app=None,
            tenant_id=None,
        )
        mock_reader.read_aggregations.assert_not_called()
        mock_reader.read_breakdowns.assert_not_called()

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
        handler: HandlerNamedQuery,
        mock_reader: MagicMock,
        body: dict[str, int | None],
        expected_window: tuple[int, int],
    ) -> None:
        """Forward accepted resolved bounds, including equality, null defaults, and zero."""
        response = handler.handle_request(_make_event(body=body))

        assert 200 == response["statusCode"]
        params = mock_reader.read_jobs_detail.call_args.kwargs
        assert expected_window == (params["timestamp_start"], params["timestamp_end"])


class TestHandlerNamedQueryValidation:
    """Tests for request validation."""

    @pytest.mark.parametrize(
        "query_name", ["runs_jobs_detail", "runs_jobs_detail_aggregation", "runs_jobs_detail_breakdowns"]
    )
    def test_both_filters_and_their_defaults_are_forwarded(
        self, handler: HandlerNamedQuery, mock_reader: MagicMock, query_name: str
    ) -> None:
        filters = {"source_app": "MixedApp", "tenant_id": "MixedTenant"}
        window = {"timestamp_start": 1000, "timestamp_end": 2000}
        response = handler.handle_request(_make_event(query_name=query_name, body={**window, **filters}))

        assert 200 == response["statusCode"]
        read = {
            "runs_jobs_detail": mock_reader.read_jobs_detail,
            "runs_jobs_detail_aggregation": mock_reader.read_aggregations,
            "runs_jobs_detail_breakdowns": mock_reader.read_breakdowns,
        }[query_name]
        pagination = {"cursor": None, "limit": 50} if query_name == "runs_jobs_detail" else {}
        read.assert_called_once_with(**window, **filters, **pagination)

        response = handler.handle_request(_make_event(query_name=query_name))

        assert 200 == response["statusCode"]
        assert {"source_app": None, "tenant_id": None} == {field: read.call_args.kwargs[field] for field in filters}

    @pytest.mark.parametrize(
        "query_name", ["runs_jobs_detail", "runs_jobs_detail_aggregation", "runs_jobs_detail_breakdowns"]
    )
    @pytest.mark.parametrize("field_name", ["source_app", "tenant_id"])
    @pytest.mark.parametrize("value", [123])
    def test_invalid_filter_is_rejected_before_reading(
        self,
        handler: HandlerNamedQuery,
        mock_reader: MagicMock,
        caplog: pytest.LogCaptureFixture,
        query_name: str,
        field_name: str,
        value: Any,
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event(query_name=query_name, body={field_name: value}))

        assert 400 == response["statusCode"]
        assert f"Field '{field_name}' must be a string or null." == json.loads(response["body"])["errors"][0]["message"]
        mock_reader.read_jobs_detail.assert_not_called()
        mock_reader.read_aggregations.assert_not_called()
        mock_reader.read_breakdowns.assert_not_called()
        assert ["Request rejected: query filter must be a string or null."] == [
            record.getMessage() for record in caplog.records
        ]
        assert field_name == caplog.records[0].field

    @pytest.mark.parametrize(
        "query_name, body",
        [
            ("runs_jobs_detail", {"timestamp_start": 2000, "timestamp_end": 1000}),
            ("runs_jobs_detail", {"timestamp_end": NOW_MS - POSTGRES_DEFAULT_WINDOW_MS - 1}),
            ("runs_jobs_detail_aggregation", {"timestamp_end": NOW_MS - POSTGRES_DEFAULT_WINDOW_MS - 1}),
            ("runs_jobs_detail_breakdowns", {"timestamp_end": NOW_MS - POSTGRES_DEFAULT_WINDOW_MS - 1}),
        ],
    )
    def test_reversed_window_is_rejected_before_reading(
        self,
        handler: HandlerNamedQuery,
        mock_reader: MagicMock,
        caplog: pytest.LogCaptureFixture,
        query_name: str,
        body: dict[str, int],
    ) -> None:
        """Reject reversed explicit or defaulted bounds before every named-query reader."""
        with caplog.at_level(logging.WARNING, logger="src.utils.utils"):
            response = handler.handle_request(_make_event(query_name=query_name, body=body))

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
        mock_reader.read_jobs_detail.assert_not_called()
        mock_reader.read_aggregations.assert_not_called()
        mock_reader.read_breakdowns.assert_not_called()
        assert ["Request rejected: timestamp_start exceeds timestamp_end."] == [
            record.getMessage() for record in caplog.records
        ]
        assert body.get("timestamp_start", NOW_MS - POSTGRES_DEFAULT_WINDOW_MS) == caplog.records[0].timestamp_start
        assert body["timestamp_end"] == caplog.records[0].timestamp_end

    def test_future_start_without_end_is_rejected(
        self, handler: HandlerNamedQuery, mock_reader: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Reject a supplied start beyond the default end."""
        with caplog.at_level(logging.WARNING, logger="src.utils.utils"):
            response = handler.handle_request(_make_event(body={"timestamp_start": NOW_MS + 1}))

        assert 400 == response["statusCode"]
        assert [] == mock_reader.mock_calls
        assert 1 == len(caplog.records)
        assert NOW_MS + 1 == caplog.records[0].timestamp_start
        assert NOW_MS == caplog.records[0].timestamp_end

    def test_unknown_topic_returns_404(self, handler: HandlerNamedQuery, mock_reader: MagicMock) -> None:
        """Reject an unknown topic before parsing the body or reading."""
        response = handler.handle_request(_make_event(topic="nonexistent.topic", body="invalid json"))

        assert 404 == response["statusCode"]
        assert [] == mock_reader.mock_calls

    def test_unsupported_topic_returns_400(self, handler: HandlerNamedQuery, mock_reader: MagicMock) -> None:
        """Test that a known but unsupported topic returns 400."""
        response = handler.handle_request(_make_event(topic="public.cps.za.test"))

        assert 400 == response["statusCode"]
        assert [] == mock_reader.mock_calls

    def test_missing_topic_name_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that missing topic_name path parameter returns 400."""
        event = _make_event()
        event["pathParameters"] = {"query_name": "runs_jobs_detail"}

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert "topic_name" in body["errors"][0]["message"]

    def test_missing_query_name_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that missing query_name path parameter returns 400."""
        event = _make_event()
        event["pathParameters"] = {"topic_name": "public.cps.za.runs"}

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert "query_name" in body["errors"][0]["message"]

    def test_null_query_name_is_rejected_before_reading(
        self, handler: HandlerNamedQuery, mock_reader: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Treat a null query name as missing rather than raising during normalization."""
        with caplog.at_level(logging.WARNING, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event(query_name=None, body="invalid json"))

        assert 400 == response["statusCode"]
        assert "Missing path parameter 'query_name'." == json.loads(response["body"])["errors"][0]["message"]
        assert ["Request rejected: path parameter 'query_name' is missing."] == [
            record.getMessage() for record in caplog.records
        ]
        assert [] == mock_reader.mock_calls

    @pytest.mark.parametrize(
        "query_name",
        [
            "does_not_exist",
            "runs_jobs_detail_cursor",
            "runs_jobs_detail_aggregation_summary",
        ],
    )
    def test_unknown_query_name_returns_400(
        self, topics: dict[str, dict[str, Any]], query_name: str, mocker: MockerFixture
    ) -> None:
        """Reject unknown and internal names before loading SQL or accessing the database."""
        load = mocker.patch("src.readers.reader_postgres.aiosql.from_path")
        config = mocker.patch.object(ReaderPostgres, "_require_connection_config")
        handler = HandlerNamedQuery(topics, ReaderPostgres())
        response = handler.handle_request(_make_event(query_name=query_name))

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert f"Query '{query_name}' is not supported." == body["errors"][0]["message"]
        load.assert_not_called()
        config.assert_not_called()

    def test_invalid_json_body_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that non-JSON body returns 400."""
        event = _make_event()
        event["body"] = "not json"

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]

    def test_non_dict_json_body_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that a JSON array body returns 400."""
        event = _make_event()
        event["body"] = "[1, 2, 3]"

        response = handler.handle_request(event)

        assert 400 == response["statusCode"]

    @pytest.mark.parametrize("field, value", [("timestamp_start", "bad"), ("timestamp_end", True)])
    def test_invalid_timestamp_returns_400(self, handler: HandlerNamedQuery, field: str, value: Any) -> None:
        """Reject noninteger timestamps, including booleans."""
        response = handler.handle_request(_make_event(body={field: value}))

        assert 400 == response["statusCode"]

    @pytest.mark.parametrize("body", [{"cursor": "bad"}, {"cursor": True}])
    def test_invalid_cursor_returns_400(self, handler: HandlerNamedQuery, body: dict[str, Any]) -> None:
        """Test that noninteger and boolean cursors return 400."""
        response = handler.handle_request(_make_event(body=body))

        assert 400 == response["statusCode"]

    def test_null_limit_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that an explicit null limit is rejected instead of defaulted."""
        response = handler.handle_request(_make_event(body={"limit": None}))

        assert 400 == response["statusCode"]

    def test_invalid_limit_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that non-positive limit returns 400."""
        response = handler.handle_request(_make_event(body={"limit": 0}))

        assert 400 == response["statusCode"]

    def test_boolean_limit_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that boolean limit is rejected."""
        response = handler.handle_request(_make_event(body={"limit": True}))

        assert 400 == response["statusCode"]

    @pytest.mark.parametrize(
        "event_kwargs, expected_message",
        [
            ({"topic": "nonexistent.topic"}, "Request rejected: unknown topic."),
            ({"topic": "public.cps.za.test"}, "Request rejected: topic is not supported for stats."),
            ({"body": "not json"}, "Request rejected: request body is not valid JSON."),
            ({"body": "[1]"}, "Request rejected: request body is not a JSON object."),
            ({"body": {"cursor": "bad"}}, "Request rejected: field must be an integer."),
            ({"body": {"limit": 0}}, "Request rejected: field 'limit' is not a positive integer."),
        ],
    )
    def test_rejected_request_logs_exactly_one_warning(
        self,
        handler: HandlerNamedQuery,
        caplog: pytest.LogCaptureFixture,
        event_kwargs: dict[str, Any],
        expected_message: str,
    ) -> None:
        """Every rejected request is explained by exactly one warning."""
        with caplog.at_level(logging.WARNING, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event(**event_kwargs))

        assert response["statusCode"] in (400, 404)
        assert [expected_message] == [record.getMessage() for record in caplog.records]

    @pytest.mark.parametrize(
        "query_name, body, expected_message",
        [
            (
                "runs_jobs_detail",
                {"source_app": 123, "limit": 0},
                "Field 'source_app' must be a string or null.",
            ),
            (
                "runs_jobs_detail_aggregation",
                {"timestamp_start": "bad", "cursor": None},
                "Field 'timestamp_start' must be an integer.",
            ),
        ],
    )
    def test_window_and_filters_are_validated_before_pagination(
        self,
        handler: HandlerNamedQuery,
        mock_reader: MagicMock,
        caplog: pytest.LogCaptureFixture,
        query_name: str,
        body: dict[str, Any],
        expected_message: str,
    ) -> None:
        """Validate shared fields before pagination for every query."""
        with caplog.at_level(logging.WARNING, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event(query_name=query_name, body=body))

        assert 400 == response["statusCode"]
        assert expected_message == json.loads(response["body"])["errors"][0]["message"]
        assert 1 == len(caplog.records)
        assert [] == mock_reader.mock_calls


class TestHandlerNamedQueryErrors:
    """Tests for error handling."""

    @pytest.mark.parametrize(
        "query_name, reader_method",
        [
            ("runs_jobs_detail", "read_jobs_detail"),
            ("runs_jobs_detail_aggregation", "read_aggregations"),
            ("runs_jobs_detail_breakdowns", "read_breakdowns"),
        ],
    )
    def test_database_error_is_sanitized_and_logged_once(
        self,
        handler: HandlerNamedQuery,
        mock_reader: MagicMock,
        caplog: pytest.LogCaptureFixture,
        query_name: str,
        reader_method: str,
    ) -> None:
        """Return one sanitized database error with the failing query's name."""
        getattr(mock_reader, reader_method).side_effect = RuntimeError("private database detail")

        with caplog.at_level(logging.ERROR, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event(query_name=query_name))

        assert 500 == response["statusCode"]
        body = json.loads(response["body"])
        assert False is body["success"]
        assert "database" == body["errors"][0]["type"]
        assert "Named query failed." == body["errors"][0]["message"]
        assert "private database detail" not in response["body"]
        assert ["Named query failed."] == [record.getMessage() for record in caplog.records]
        record = caplog.records[0]
        assert query_name == record.query_name
        assert "public.cps.za.runs" == json.loads(powertools_logger.registered_formatter.format(record))["topic"]

    def test_sql_configuration_failure_returns_sanitized_500(
        self,
        topics: dict[str, dict[str, Any]],
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Test that a SQL load failure returns a sanitized 500 with one error log and no database access."""
        mocker.patch("src.readers.reader_postgres.aiosql.from_path", side_effect=SQLParseException("secret"))
        connection = mocker.patch.object(ReaderPostgres, "_get_connection")
        handler = HandlerNamedQuery(topics=topics, reader_postgres=ReaderPostgres())

        with caplog.at_level(logging.ERROR, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event())

        assert 500 == response["statusCode"]
        assert "configuration" == json.loads(response["body"])["errors"][0]["type"]
        assert "secret" not in response["body"]
        assert 1 == len(caplog.records)
        connection.assert_not_called()


class TestHandlerAggregationQuery:
    """Tests for the window-wide aggregation branch (`runs_jobs_detail_aggregation`)."""

    def test_returns_200_with_aggregations(self, handler: HandlerNamedQuery, mock_reader: MagicMock) -> None:
        """Test that a supported aggregation query returns 200 with an `aggregations` key, not `data`/`pagination`."""
        response = handler.handle_request(_make_event(query_name="runs_jobs_detail_aggregation"))

        assert 200 == response["statusCode"]
        body = json.loads(response["body"])
        assert True is body["success"]
        assert "aggregations" in body
        assert "data" not in body
        assert "pagination" not in body
        assert 1 == body["aggregations"]["total_runs"]
        mock_reader.read_aggregations.assert_called_once_with(
            timestamp_start=NOW_MS - POSTGRES_DEFAULT_WINDOW_MS,
            timestamp_end=NOW_MS,
            source_app=None,
            tenant_id=None,
        )
        mock_reader.read_jobs_detail.assert_not_called()
        mock_reader.read_breakdowns.assert_not_called()

    @pytest.mark.parametrize(
        "query_name",
        ["runs_jobs_detail_aggregation", "runs_jobs_detail_breakdowns"],
    )
    def test_cursor_or_limit_in_body_returns_400(
        self,
        handler: HandlerNamedQuery,
        mock_reader: MagicMock,
        caplog: pytest.LogCaptureFixture,
        query_name: str,
    ) -> None:
        """Reject pagination keys even when null, with one query-independent warning."""
        with caplog.at_level(logging.WARNING, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event(query_name=query_name, body={"cursor": None, "limit": None}))

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert "Field(s) cursor, limit are not supported for this query." == body["errors"][0]["message"]
        assert ["Request rejected: pagination fields are not supported for this query."] == [
            record.getMessage() for record in caplog.records
        ]
        assert ["cursor", "limit"] == caplog.records[0].unsupported_fields
        assert [] == mock_reader.mock_calls


class TestHandlerBreakdownQuery:
    """Return only the dedicated distributions with stable serialized field order."""

    def test_response_shape_and_field_order(self, handler: HandlerNamedQuery, mock_reader: MagicMock) -> None:
        response = handler.handle_request(_make_event(query_name="runs_jobs_detail_breakdowns"))

        assert 200 == response["statusCode"]
        body = json.loads(response["body"])
        assert {"success", "statusCode", "breakdowns"} == set(body)
        assert {"window", "by_tenant", "by_source"} == set(body["breakdowns"])
        for dimension, identifier in (("by_tenant", "tenant_id"), ("by_source", "source_app")):
            row = body["breakdowns"][dimension][0]
            assert [identifier, "total", "succeeded", "failed", "killed", "skipped"] == list(row)
            assert 4 == row["total"]
            assert row["failed"] > row["succeeded"]
        mock_reader.read_breakdowns.assert_called_once_with(
            timestamp_start=NOW_MS - POSTGRES_DEFAULT_WINDOW_MS,
            timestamp_end=NOW_MS,
            source_app=None,
            tenant_id=None,
        )
        mock_reader.read_jobs_detail.assert_not_called()
        mock_reader.read_aggregations.assert_not_called()
