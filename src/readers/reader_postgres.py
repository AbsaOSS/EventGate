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

"""Postgres reader for run/job statistics."""

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import Any

import aiosql
import psycopg2.extensions
from aiosql.utils import SQLLoadException, SQLParseException
from botocore.exceptions import BotoCoreError, ClientError

from src.readers.aggregation_models import (
    AggregationsWindow,
    RunsJobsAggregations,
    RunsJobsBreakdowns,
    SourceBreakdown,
    TenantBreakdown,
    Timeline,
    TimelineEntry,
)
from src.utils.constants import (
    AGGREGATION_BUCKET_THRESHOLD_MS,
    POSTGRES_DEFAULT_LIMIT,
    POSTGRES_DEFAULT_WINDOW_MS,
    POSTGRES_MAX_LIMIT,
    POSTGRES_STATEMENT_TIMEOUT_MS,
    REQUIRED_CONNECTION_FIELDS,
    TIMELINE_BUCKET_DAY,
    TIMELINE_BUCKET_HOUR,
)
from src.utils.postgres_base import PostgresConfig, PsycopgError, PostgresBase
from src.utils.utils import Pagination, QueryRow
from src.writers.writer import HealthCheckError

logger = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).parent / "sql"

type DbRow = tuple[Any, ...]
type RawQueryResult = tuple[list[str], list[DbRow]]
type AggregationQueryResult = tuple[dict[str, Any], list[dict[str, Any]]]


class QueryConfigurationError(RuntimeError):
    """Reader SQL could not be loaded or is missing a required statement."""


@dataclass(frozen=True)
class ReaderQueries:
    """Typed holder for the runs reader's SQL statements."""

    jobs_detail: str
    aggregation_summary: str
    aggregation_timeline: str
    breakdowns: str


class ReaderPostgres(PostgresBase):
    """Read-only Postgres accessor for run/job statistics."""

    def __init__(self) -> None:
        super().__init__()
        logger.debug("Initialized PostgreSQL reader.")

    def _connect_options(self) -> str | None:
        """Set statement timeout and read-only mode for reader connections."""
        return f"-c statement_timeout={POSTGRES_STATEMENT_TIMEOUT_MS} -c default_transaction_read_only=on"

    @cached_property
    def _queries(self) -> ReaderQueries:
        """Load and cache the required SQL statements without accessing the database."""
        try:
            queries = aiosql.from_path(_SQL_DIR / "runs.sql", "psycopg2")
            return ReaderQueries(
                jobs_detail=getattr(queries, "runs_jobs_detail").sql,
                aggregation_summary=getattr(queries, "runs_jobs_detail_aggregation_summary").sql,
                aggregation_timeline=getattr(queries, "runs_jobs_detail_aggregation_timeline").sql,
                breakdowns=getattr(queries, "runs_jobs_detail_breakdowns").sql,
            )
        except (OSError, ValueError, AttributeError, SQLLoadException, SQLParseException) as exc:
            raise QueryConfigurationError("SQL query configuration error.") from exc

    def _require_connection_config(self) -> PostgresConfig:
        """Load and validate the PostgreSQL connection config, or raise.
        Returns:
            The validated connection config dict.
        Raises:
            RuntimeError: On config retrieval errors or missing required fields.
        """
        try:
            config = self._pg_config
        except (BotoCoreError, ClientError, ValueError, KeyError) as exc:
            raise RuntimeError(f"PostgreSQL configuration error: {exc}") from exc

        if not config.get("database"):
            raise RuntimeError("PostgreSQL config missing: database.")

        missing = [field for field in REQUIRED_CONNECTION_FIELDS if not config.get(field)]
        if missing:
            raise RuntimeError(f"PostgreSQL config missing: {', '.join(missing)}.")

        return config

    def read_stats(
        self,
        timestamp_start: int | None = None,
        timestamp_end: int | None = None,
        cursor: int | None = None,
        limit: int = POSTGRES_DEFAULT_LIMIT,
    ) -> tuple[list[QueryRow], Pagination]:
        """Query run/job statistics with keyset pagination.
        Args:
            timestamp_start: Start of time window in epoch milliseconds.
                Defaults to *now - 7 days*.
            timestamp_end: End of time window in epoch milliseconds.
                Defaults to *now*.
            cursor: Last `internal_id` from previous page (keyset pagination).
            limit: Maximum number of rows per page.
        Returns:
            Tuple of (rows, pagination), where each row is a dict with
            raw and computed columns and pagination contains cursor info.
        Raises:
            RuntimeError: On database connectivity or query errors.
        """
        queries = self._queries
        self._require_connection_config()

        limit = max(1, min(limit, POSTGRES_MAX_LIMIT))
        ts_start, ts_end = self._resolve_window(timestamp_start, timestamp_end)

        started_at = time.perf_counter()
        logger.debug(
            "Running stats query.",
            extra={"ts_start": ts_start, "ts_end": ts_end, "cursor": cursor, "limit": limit},
        )
        col_names, raw_rows = self._execute_read(
            lambda conn: self._run_jobs_detail_query(conn, queries.jobs_detail, ts_start, ts_end, cursor, limit),
            "Database query error",
        )

        rows = [dict(zip(col_names, row, strict=True)) for row in raw_rows]

        has_more = len(rows) > limit
        if has_more:
            rows = rows[:limit]

        next_cursor: int | None = None
        if has_more and rows:
            next_cursor = rows[-1]["internal_id"]

        rows = [self._format_row(row) for row in rows]

        pagination: Pagination = {
            "cursor": next_cursor,
            "has_more": has_more,
            "limit": limit,
        }

        logger.debug(
            "Stats query returned rows.",
            extra={
                "row_count": len(rows),
                "has_more": has_more,
                "query_duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
            },
        )
        return rows, pagination

    def read_jobs_detail(
        self,
        timestamp_start: int | None = None,
        timestamp_end: int | None = None,
        cursor: int | None = None,
        limit: int = POSTGRES_DEFAULT_LIMIT,
        source_app: str | None = None,
        tenant_id: str | None = None,
    ) -> tuple[list[QueryRow], Pagination]:
        """Read run/job details with keyset pagination and optional filters.
        Args:
            timestamp_start: Start of time window in epoch milliseconds (default to *now - 7 days*).
            timestamp_end: End of time window in epoch milliseconds (default to *now*).
            cursor: Last `internal_id` from previous page (keyset pagination).
            limit: Maximum number of rows per page.
            source_app: Exact source application filter, or `None` for all applications.
            tenant_id: Exact raw tenant identifier filter, or `None` for all tenants.
        Returns:
            Tuple of (rows, pagination), where each row is a dict with raw and
            computed columns and pagination contains cursor info.
        Raises:
            RuntimeError: On SQL configuration or database connectivity/query errors.
        """
        queries = self._queries
        self._require_connection_config()

        limit = max(1, min(limit, POSTGRES_MAX_LIMIT))
        ts_start, ts_end = self._resolve_window(timestamp_start, timestamp_end)

        col_names, raw_rows = self._execute_read(
            lambda conn: self._run_jobs_detail_query(
                conn, queries.jobs_detail, ts_start, ts_end, cursor, limit, source_app, tenant_id
            ),
            "Database query error",
        )

        rows = [dict(zip(col_names, row, strict=True)) for row in raw_rows]

        has_more = len(rows) > limit
        if has_more:
            rows = rows[:limit]

        next_cursor: int | None = None
        if has_more and rows:
            next_cursor = rows[-1]["internal_id"]

        rows = [self._format_runs_jobs_detail_row(row) for row in rows]

        pagination: Pagination = {
            "cursor": next_cursor,
            "has_more": has_more,
            "limit": limit,
        }

        logger.debug(
            "Jobs detail query returned rows.", extra={"query_name": "runs_jobs_detail", "row_count": len(rows)}
        )
        return rows, pagination

    def _run_jobs_detail_query(
        self,
        connection: psycopg2.extensions.connection,
        sql: str,
        ts_start: int,
        ts_end: int,
        cursor: int | None,
        limit: int,
        source_app: str | None = None,
        tenant_id: str | None = None,
    ) -> RawQueryResult:
        """Execute the shared stats/detail SQL with all optional parameters."""
        params: dict[str, Any] = {
            "ts_start": ts_start,
            "ts_end": ts_end,
            "lim": limit + 1,
            "cursor_id": cursor,
            "source_app": source_app,
            "tenant_id": tenant_id,
        }
        return self._run_query(connection, sql, params)

    @contextmanager
    def _read_cursor(self, connection: psycopg2.extensions.connection) -> Iterator[psycopg2.extensions.cursor]:
        """Close the read cursor and release its transaction on every exit."""
        try:
            with connection.cursor() as db_cursor:
                yield db_cursor
        finally:
            # Closing the cursor alone leaves SELECT's implicit transaction open.
            try:
                connection.rollback()
            except PsycopgError:
                logger.debug("Failed to close the implicit transaction. Closing cached connection.", exc_info=True)
                self._close_connection()

    def _run_query(
        self,
        connection: psycopg2.extensions.connection,
        sql: str,
        params: dict[str, Any],
    ) -> RawQueryResult:
        """Execute one SELECT and release its implicit read-only transaction."""
        with self._read_cursor(connection) as db_cursor:
            db_cursor.execute(sql, params)
            if db_cursor.description is None:
                raise RuntimeError("Query returned no result description.")
            col_names = [desc[0] for desc in db_cursor.description]
            raw_rows = db_cursor.fetchall()
        return col_names, raw_rows

    def _execute_read[T](self, operation: Callable[[psycopg2.extensions.connection], T], error_label: str) -> T:
        """Run a read with retry; on `PsycopgError` close the cached connection and raise `RuntimeError`."""
        try:
            return self._execute_with_retry(operation)
        except PsycopgError as exc:
            self._close_connection()
            raise RuntimeError(f"{error_label}: {exc}") from exc

    @staticmethod
    def _resolve_window(timestamp_start: int | None, timestamp_end: int | None) -> tuple[int, int]:
        """Apply the default window (*now - 7 days* to *now*) to missing epoch-millisecond bounds."""
        now_ms = int(time.time() * 1000)
        ts_start = timestamp_start if timestamp_start is not None else (now_ms - POSTGRES_DEFAULT_WINDOW_MS)
        ts_end = timestamp_end if timestamp_end is not None else now_ms
        return ts_start, ts_end

    def read_aggregations(
        self,
        timestamp_start: int | None = None,
        timestamp_end: int | None = None,
        source_app: str | None = None,
        tenant_id: str | None = None,
    ) -> RunsJobsAggregations:
        """Read window-wide run/job aggregations and a bucketed timeline.
        Args:
            timestamp_start: Start of time window in epoch milliseconds (default to *now - 7 days*).
            timestamp_end: End of time window in epoch milliseconds (default to *now*).
            source_app: Exact source application filter, or `None` for all applications.
            tenant_id: Exact raw tenant identifier filter, or `None` for all tenants.
        Returns:
            `RunsJobsAggregations` with window-wide totals, success rate, and a bucketed timeline.
        Raises:
            RuntimeError: On SQL configuration or database connectivity/query errors.
        """
        queries = self._queries
        self._require_connection_config()

        ts_start, ts_end = self._resolve_window(timestamp_start, timestamp_end)

        window_ms = ts_end - ts_start
        bucket = TIMELINE_BUCKET_HOUR if window_ms <= AGGREGATION_BUCKET_THRESHOLD_MS else TIMELINE_BUCKET_DAY
        summary_row, timeline_rows = self._execute_read(
            lambda conn: self._run_aggregation_queries(
                conn,
                queries.aggregation_summary,
                queries.aggregation_timeline,
                ts_start,
                ts_end,
                source_app,
                tenant_id,
                bucket,
            ),
            "Database aggregation query error",
        )

        aggregations = self._build_aggregations(ts_start, ts_end, bucket, summary_row, timeline_rows)

        logger.debug(
            "Aggregation query returned timeline buckets.",
            extra={"query_name": "runs_jobs_detail_aggregation", "bucket_count": len(timeline_rows)},
        )
        return aggregations

    def read_breakdowns(
        self,
        timestamp_start: int | None = None,
        timestamp_end: int | None = None,
        source_app: str | None = None,
        tenant_id: str | None = None,
    ) -> RunsJobsBreakdowns:
        """Read complete tenant/source job-row distributions for the selected window.
        Args:
            timestamp_start: Inclusive parent-run start in epoch milliseconds, default *now - 7 days*.
            timestamp_end: Inclusive end bound on parent-run start in epoch milliseconds, default *now*.
            source_app: Exact source application filter, or `None` for all applications.
            tenant_id: Exact raw tenant identifier filter, or `None` for all tenants.
        Returns:
            Both distributions, ordered by identifier, with the resolved window.
        Raises:
            RuntimeError: On SQL configuration or database connectivity/query errors.
        """
        queries = self._queries
        self._require_connection_config()
        ts_start, ts_end = self._resolve_window(timestamp_start, timestamp_end)
        params = {"ts_start": ts_start, "ts_end": ts_end, "source_app": source_app, "tenant_id": tenant_id}

        columns, raw_rows = self._execute_read(
            lambda conn: self._run_query(conn, queries.breakdowns, params), "Database breakdown query error"
        )

        by_tenant: list[TenantBreakdown] = []
        by_source: list[SourceBreakdown] = []
        for values in raw_rows:
            row = dict(zip(columns, values, strict=True))
            identifier = row.pop("identifier")
            if row.pop("is_source"):
                by_source.append(SourceBreakdown(source_app=identifier, **row))
            else:
                by_tenant.append(TenantBreakdown(tenant_id=identifier, **row))

        logger.debug(
            "Breakdown query returned groups.",
            extra={"query_name": "runs_jobs_detail_breakdowns", "group_count": len(raw_rows)},
        )
        return RunsJobsBreakdowns(
            window=AggregationsWindow(timestamp_start=ts_start, timestamp_end=ts_end),
            by_tenant=by_tenant,
            by_source=by_source,
        )

    def _run_aggregation_queries(
        self,
        connection: psycopg2.extensions.connection,
        summary_sql: str,
        timeline_sql: str,
        ts_start: int,
        ts_end: int,
        source_app: str | None,
        tenant_id: str | None,
        bucket: str,
    ) -> AggregationQueryResult:
        """Execute summary and timeline queries within one read-only snapshot."""
        params = {
            "ts_start": ts_start,
            "ts_end": ts_end,
            "source_app": source_app,
            "tenant_id": tenant_id,
        }
        with self._read_cursor(connection) as db_cursor:
            db_cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            # Summary: single aggregate row for the whole window.
            db_cursor.execute(summary_sql, params)
            if db_cursor.description is None:
                raise RuntimeError("Aggregation query returned no result description.")
            summary_cols = [desc[0] for desc in db_cursor.description]
            summary_values = db_cursor.fetchone()
            summary_row = dict(zip(summary_cols, summary_values, strict=True)) if summary_values else {}

            # Timeline: bucketed rows for the heatmap.
            db_cursor.execute(timeline_sql, {**params, "bucket": bucket})
            if db_cursor.description is None:
                raise RuntimeError("Timeline query returned no result description.")
            timeline_cols = [desc[0] for desc in db_cursor.description]
            timeline_rows = [dict(zip(timeline_cols, row, strict=True)) for row in db_cursor.fetchall()]
        return summary_row, timeline_rows

    @staticmethod
    def _build_aggregations(
        ts_start: int,
        ts_end: int,
        bucket: str,
        summary_row: dict[str, Any],
        timeline_rows: list[dict[str, Any]],
    ) -> RunsJobsAggregations:
        """Shape raw summary/timeline rows into a typed `RunsJobsAggregations`."""
        total_runs = summary_row.get("total_runs") or 0
        succeeded = summary_row.get("succeeded") or 0
        failed = summary_row.get("failed") or 0
        avg_duration_ms = summary_row.get("avg_duration_ms")

        return RunsJobsAggregations(
            window=AggregationsWindow(timestamp_start=ts_start, timestamp_end=ts_end),
            total_runs=total_runs,
            total_tenants=summary_row.get("total_tenants") or 0,
            total_catalogs=summary_row.get("total_catalogs") or 0,
            succeeded=succeeded,
            failed=failed,
            killed=summary_row.get("killed") or 0,
            skipped=summary_row.get("skipped") or 0,
            success_rate=round((succeeded / total_runs) * 100, 1) if total_runs else 0.0,
            avg_duration_ms=round(avg_duration_ms) if avg_duration_ms is not None else None,
            timeline=Timeline(
                bucket=bucket,
                entries=[
                    TimelineEntry(
                        bucket_start=int(row["bucket_start"]),
                        total=row["total"],
                        succeeded=row["succeeded"],
                        failed=row["failed"],
                        killed=row["killed"],
                        skipped=row["skipped"],
                    )
                    for row in timeline_rows
                ],
            ),
        )

    @staticmethod
    def _format_runs_jobs_detail_row(row: dict[str, Any]) -> dict[str, Any]:
        """Add computed columns to a `runs_jobs_detail` result row.
        Args:
            row: Raw database row dict.
        Returns:
            Row dict enriched with computed fields.
        """
        ts_start = row.get("timestamp_start")
        ts_end = row.get("timestamp_end")

        # run_date: date portion of the job-level timestamp_start (DD-MM-YYYY, UTC).
        if ts_start is not None:
            row["run_date"] = datetime.fromtimestamp(ts_start / 1000, tz=timezone.utc).strftime("%d-%m-%Y")
        else:
            row["run_date"] = None

        # run_status: message reclassification on all rows, else the raw status.
        status = str(row.get("status", "")).lower()
        message = str(row.get("message") or "").lower()
        if "no data" in message:
            row["run_status"] = "no data received"
        elif "no records to send" in message:
            row["run_status"] = "no data produced"
        elif "timeout" in message:
            row["run_status"] = "timeout"
        else:
            row["run_status"] = status

        # formatted_tenant
        row["formatted_tenant"] = str(row.get("tenant_id", "")).lower()

        # elapsed_time: difference in milliseconds between job end and start.
        if ts_start is not None and ts_end is not None:
            row["elapsed_time"] = ts_end - ts_start
        else:
            row["elapsed_time"] = None

        # start_time / end_time: formatted job timestamps (UTC).
        if ts_start is not None:
            row["start_time"] = datetime.fromtimestamp(ts_start / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        else:
            row["start_time"] = None

        if ts_end is not None:
            row["end_time"] = datetime.fromtimestamp(ts_end / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        else:
            row["end_time"] = None

        return row

    @staticmethod
    def _format_row(row: dict[str, Any]) -> dict[str, Any]:
        """Add computed columns to a result row.
        Computed fields mirror the Qlik load-script transformations:
        `run_date`, `run_status`, `formatted_tenant`, `elapsed_time`,
        `start_time`, `end_time`.
        Args:
            row: Raw database row dict.
        Returns:
            Row dict enriched with computed fields.
        """
        run_ts_start = row.get("run_timestamp_start")
        ts_start = row.get("timestamp_start")
        ts_end = row.get("timestamp_end")

        # run_date: date portion of run-level timestamp_start (DD-MM-YYYY).
        if run_ts_start is not None:
            row["run_date"] = datetime.fromtimestamp(run_ts_start / 1000, tz=timezone.utc).strftime("%d-%m-%Y")
        else:
            row["run_date"] = None

        # run_status: derived from job status + message.
        status = str(row.get("status", "")).lower()
        message = str(row.get("message", "")).lower()
        if status == "failed":
            if "no data" in message:
                row["run_status"] = "no data received"
            elif "no records to send" in message:
                row["run_status"] = "no data produced"
            else:
                row["run_status"] = "failed"
        else:
            row["run_status"] = "succeeded"

        # formatted_tenant: lowercase tenant_id.
        row["formatted_tenant"] = str(row.get("tenant_id", "")).lower()

        # elapsed_time: difference in milliseconds between job end and start.
        if ts_start is not None and ts_end is not None:
            row["elapsed_time"] = ts_end - ts_start
        else:
            row["elapsed_time"] = None

        # start_time / end_time: formatted job timestamps (UTC).
        if ts_start is not None:
            row["start_time"] = datetime.fromtimestamp(ts_start / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        else:
            row["start_time"] = None

        if ts_end is not None:
            row["end_time"] = datetime.fromtimestamp(ts_end / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        else:
            row["end_time"] = None

        return row

    def check_health(self) -> str | None:
        """Check PostgreSQL reader health.
        Raises:
            HealthCheckError: If the reader configuration is invalid or incomplete.
        """
        if not self._secret_name or not self._secret_region:
            raise HealthCheckError("postgres secret not configured")

        try:
            pg_config = self._pg_config
        except (BotoCoreError, ClientError, RuntimeError, ValueError, KeyError) as err:
            raise HealthCheckError(str(err)) from err

        if not pg_config.get("database"):
            raise HealthCheckError("database not configured")

        missing = [field for field in REQUIRED_CONNECTION_FIELDS if not pg_config.get(field)]
        if missing:
            raise HealthCheckError(f"{missing[0]} not configured")

        return None
