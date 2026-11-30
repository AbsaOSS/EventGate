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

from src.handlers.handler_named_query import HandlerNamedQuery, JobsDetailQueryParams, NonPaginatedQueryParams
from src.readers.aggregation_models import (
    AggregationsWindow,
    RunsJobsAggregations,
    RunsJobsBreakdowns,
    SourceBreakdown,
    TenantBreakdown,
)
from src.readers.reader_postgres import ReaderPostgres
from src.utils.observability import logger as powertools_logger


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
) -> HandlerNamedQuery:
    """Create HandlerNamedQuery with mocked dependencies."""
    return HandlerNamedQuery(
        topics=topics,
        reader_postgres=mock_reader,
    )


def _make_event(
    topic: str = "public.cps.za.runs",
    query_name: str = "runs_jobs_detail",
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
        """Test successful query returns 200 with data and pagination."""
        response = handler.handle_request(_make_event())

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

        call_kwargs = mock_reader.read_jobs_detail.call_args.kwargs
        assert 1000 == call_kwargs["timestamp_start"]
        assert 2000 == call_kwargs["timestamp_end"]
        assert 42 == call_kwargs["cursor"]
        assert 25 == call_kwargs["limit"]


class TestHandlerNamedQueryValidation:
    """Tests for request validation."""

    @pytest.mark.parametrize(
        "query_name", ["runs_jobs_detail", "runs_jobs_detail_aggregation", "runs_jobs_detail_breakdowns"]
    )
    def test_both_filters_and_their_defaults_are_forwarded(
        self, handler: HandlerNamedQuery, mock_reader: MagicMock, query_name: str
    ) -> None:
        filters = {"source_app": "MixedApp", "tenant_id": "MixedTenant"}
        response = handler.handle_request(_make_event(query_name=query_name, body=filters))

        assert 200 == response["statusCode"]
        read = {
            "runs_jobs_detail": mock_reader.read_jobs_detail,
            "runs_jobs_detail_aggregation": mock_reader.read_aggregations,
            "runs_jobs_detail_breakdowns": mock_reader.read_breakdowns,
        }[query_name]
        assert filters == {field: read.call_args.kwargs[field] for field in filters}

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
        "query_name", ["runs_jobs_detail", "runs_jobs_detail_aggregation", "runs_jobs_detail_breakdowns"]
    )
    def test_reversed_window_is_rejected_before_reading(
        self,
        handler: HandlerNamedQuery,
        mock_reader: MagicMock,
        caplog: pytest.LogCaptureFixture,
        query_name: str,
    ) -> None:
        """Reject reversed explicit bounds with one warning and no database call."""
        with caplog.at_level(logging.WARNING, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(
                _make_event(query_name=query_name, body={"timestamp_start": 2000, "timestamp_end": 1000})
            )

        assert 400 == response["statusCode"]
        mock_reader.read_jobs_detail.assert_not_called()
        mock_reader.read_aggregations.assert_not_called()
        mock_reader.read_breakdowns.assert_not_called()
        assert ["Request rejected: timestamp_start exceeds timestamp_end."] == [
            record.getMessage() for record in caplog.records
        ]

    def test_unknown_topic_returns_404(self, handler: HandlerNamedQuery) -> None:
        """Test that unknown topic returns 404."""
        response = handler.handle_request(_make_event(topic="nonexistent.topic"))

        assert 404 == response["statusCode"]

    def test_unsupported_topic_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that a known but unsupported topic returns 400."""
        response = handler.handle_request(_make_event(topic="public.cps.za.test"))

        assert 400 == response["statusCode"]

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

    def test_invalid_timestamp_start_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that noninteger timestamp_start returns 400."""
        response = handler.handle_request(_make_event(body={"timestamp_start": "bad"}))

        assert 400 == response["statusCode"]

    def test_invalid_cursor_returns_400(self, handler: HandlerNamedQuery) -> None:
        """Test that noninteger cursor returns 400."""
        response = handler.handle_request(_make_event(body={"cursor": "bad"}))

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

    """Tests for error handling."""

    def test_database_error_returns_500(self, handler: HandlerNamedQuery, mock_reader: MagicMock) -> None:
        """Test that database RuntimeError returns 500."""
        mock_reader.read_jobs_detail.side_effect = RuntimeError("Database query failed")

        response = handler.handle_request(_make_event())

        assert 500 == response["statusCode"]
        body = json.loads(response["body"])
        assert False is body["success"]
        assert "database" == body["errors"][0]["type"]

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
            timestamp_start=None,
            timestamp_end=None,
            source_app=None,
            tenant_id=None,
        )
        mock_reader.read_breakdowns.assert_not_called()

    @pytest.mark.parametrize(
        "query_name, family",
        [("runs_jobs_detail_aggregation", "aggregation"), ("runs_jobs_detail_breakdowns", "breakdown")],
    )
    def test_cursor_or_limit_in_body_returns_400(
        self, handler: HandlerNamedQuery, query_name: str, family: str
    ) -> None:
        """Reject pagination fields with a family-specific error."""
        response = handler.handle_request(_make_event(query_name=query_name, body={"cursor": 1, "limit": 10}))

        assert 400 == response["statusCode"]
        body = json.loads(response["body"])
        assert f"Field(s) cursor, limit are not supported for {family} queries." == body["errors"][0]["message"]

    def test_database_error_returns_500(self, handler: HandlerNamedQuery, mock_reader: MagicMock) -> None:
        """Test that a RuntimeError from `read_aggregations` returns 500."""
        mock_reader.read_aggregations.side_effect = RuntimeError("boom")

        response = handler.handle_request(_make_event(query_name="runs_jobs_detail_aggregation"))

        assert 500 == response["statusCode"]
        body = json.loads(response["body"])
        assert "database" == body["errors"][0]["type"]
        assert "Aggregation query failed." == body["errors"][0]["message"]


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
            timestamp_start=None,
            timestamp_end=None,
            source_app=None,
            tenant_id=None,
        )
        mock_reader.read_jobs_detail.assert_not_called()
        mock_reader.read_aggregations.assert_not_called()

    def test_database_error_is_sanitized_and_logged_once(
        self, handler: HandlerNamedQuery, mock_reader: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_reader.read_breakdowns.side_effect = RuntimeError("private database detail")

        with caplog.at_level(logging.ERROR, logger="src.handlers.handler_named_query"):
            response = handler.handle_request(_make_event(query_name="runs_jobs_detail_breakdowns"))

        assert 500 == response["statusCode"]
        assert "database" == json.loads(response["body"])["errors"][0]["type"]
        assert "Breakdown query failed." == json.loads(response["body"])["errors"][0]["message"]
        assert "private database detail" not in response["body"]
        assert 1 == len(caplog.records)
        record = caplog.records[0]
        assert "runs_jobs_detail_breakdowns" == record.query_name
        assert "breakdown" == record.query_family
        assert "public.cps.za.runs" == json.loads(powertools_logger.registered_formatter.format(record))["topic"]


class TestValidateNonPaginatedEventBody:
    """Tests for `HandlerNamedQuery._validate_non_paginated_event_body`."""

    def test_returns_parsed_params_for_valid_body(self) -> None:
        """Test that a valid body with only `timestamp_start`/`timestamp_end` parses correctly."""
        result = HandlerNamedQuery._validate_non_paginated_event_body(
            json.dumps({"timestamp_start": 1000, "timestamp_end": 2000}), "aggregation"
        )

        assert NonPaginatedQueryParams(1000, 2000) == result


class TestValidateEventPathParams:
    """Parametrized tests for `HandlerNamedQuery._validate_event_path_params`."""

    @pytest.mark.parametrize(
        "path_params, expected_status, expected_message_fragment",
        [
            pytest.param(
                {"topic_name": "nonexistent.topic", "query_name": "runs_jobs_detail"},
                404,
                "nonexistent.topic",
                id="unknown_topic",
            ),
            pytest.param(
                {"topic_name": "public.cps.za.test", "query_name": "runs_jobs_detail"},
                400,
                "is not supported",
                id="known_but_unsupported_topic",
            ),
            pytest.param({"topic_name": "public.cps.za.runs"}, 400, "query_name", id="missing_query_name"),
        ],
    )
    def test_returns_error_response_for_invalid_params(
        self,
        handler: HandlerNamedQuery,
        path_params: dict[str, Any],
        expected_status: int,
        expected_message_fragment: str,
    ) -> None:
        """Test that each invalid path parameter combination returns the expected error."""
        topic_name = path_params.get("topic_name", "").lower()
        query_name = path_params.get("query_name", "").lower()

        error = handler._validate_event_path_params(topic_name, query_name)

        assert error is not None
        assert expected_status == error["statusCode"]
        body = json.loads(error["body"])
        assert expected_message_fragment in body["errors"][0]["message"]

    @pytest.mark.parametrize(
        "topic, query_name, expected_status",
        [
            ("", "runs_jobs_detail", 400),
            ("nonexistent.topic", "runs_jobs_detail", 404),
            ("public.cps.za.test", "runs_jobs_detail", 400),
            ("public.cps.za.runs", "", 400),
        ],
    )
    def test_invalid_path_bypasses_reading(
        self, handler: HandlerNamedQuery, mock_reader: MagicMock, topic: str, query_name: str, expected_status: int
    ) -> None:
        response = handler.handle_request(_make_event(topic=topic, query_name=query_name))

        assert expected_status == response["statusCode"]
        mock_reader.read_jobs_detail.assert_not_called()

    def test_returns_none_for_valid_params(self, handler: HandlerNamedQuery) -> None:
        """Test that valid path parameters return None (no error)."""
        topic_name = "public.cps.za.runs"
        query_name = "runs_jobs_detail"

        error = handler._validate_event_path_params(topic_name, query_name)

        assert error is None


class TestValidateJobsDetailEventBody:
    """Parametrized tests for `HandlerNamedQuery._validate_jobs_detail_event_body`."""

    @pytest.mark.parametrize(
        "body, expected_status, expected_message_fragment",
        [
            pytest.param("not json", 400, "valid JSON", id="invalid_json"),
            pytest.param("[1, 2, 3]", 400, "JSON object", id="non_dict_json"),
            pytest.param(json.dumps({"timestamp_start": "bad"}), 400, "timestamp_start", id="invalid_timestamp_start"),
            pytest.param(json.dumps({"timestamp_end": "bad"}), 400, "timestamp_end", id="invalid_timestamp_end"),
            pytest.param(json.dumps({"cursor": "bad"}), 400, "cursor", id="invalid_cursor"),
            pytest.param(json.dumps({"limit": 0}), 400, "limit", id="non_positive_limit"),
            pytest.param(json.dumps({"limit": True}), 400, "limit", id="boolean_limit"),
        ],
    )
    def test_returns_error_response_for_invalid_body(
        self, body: str, expected_status: int, expected_message_fragment: str
    ) -> None:
        """Test that each invalid body returns the expected error."""
        result = HandlerNamedQuery._validate_jobs_detail_event_body(body)

        assert isinstance(result, dict)
        assert expected_status == result["statusCode"]
        parsed_body = json.loads(result["body"])
        assert expected_message_fragment in parsed_body["errors"][0]["message"]

    @pytest.mark.parametrize(
        "body, expected_params",
        [
            pytest.param(None, JobsDetailQueryParams(None, None, None, 50), id="none_body_uses_defaults"),
            pytest.param("{}", JobsDetailQueryParams(None, None, None, 50), id="empty_object_uses_defaults"),
            pytest.param(
                json.dumps({"timestamp_start": 1000, "timestamp_end": 2000, "cursor": 42, "limit": 25}),
                JobsDetailQueryParams(1000, 2000, 42, 25),
                id="full_body",
            ),
        ],
    )
    def test_returns_parsed_params_for_valid_body(
        self, body: str | None, expected_params: JobsDetailQueryParams
    ) -> None:
        """Test that valid bodies are parsed into the expected `JobsDetailQueryParams`."""
        result = HandlerNamedQuery._validate_jobs_detail_event_body(body)

        assert expected_params == result
