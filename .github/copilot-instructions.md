Copilot instructions for EventGate

Purpose
AWS Lambda event gateway that receives messages via API Gateway and dispatches them to Kafka, EventBridge, and PostgreSQL.

Structure
- Main lambda (event ingestion): `src/event_gate_lambda.py`
- Stats lambda (read-only queries): `src/event_stats_lambda.py`
- Shared config loading: `src/utils/config_loader.py`
- Handlers: `src/handlers/` (HandlerApi, HandlerToken, HandlerTopic, HandlerHealth, HandlerStats, HandlerNamedQuery)
- Writers: `src/writers/` (inherit from `Writer` base class)
- Readers: `src/readers/` (read-only database access for stats)
- Named queries: `POST /stats/{topic}/query/{query_name}`; `HandlerNamedQuery._query_routes` explicitly exposes `runs_jobs_detail`, `runs_jobs_detail_aggregation`, and `runs_jobs_detail_breakdowns`
  - `src/readers/sql/runs.sql` contains four statements: detail, aggregation summary, parameterized timeline, and breakdowns
  - Stats and named detail share SQL with optional cursor/source/tenant filters, but retain their separate response formatters
  - Aggregation and breakdown routes have no `cursor`/`limit`; all named routes accept optional exact-match `source_app`/`tenant_id`/`status` filters (`null` = no filter)
  - SQL loading is lazy/cached through `ReaderQueries`; internal SQL statements never become public routes automatically
  - Add another topic-oriented SQL file only when another topic is supported
  - aiosql methods are dynamic: access with `getattr(queries, "name").sql`
- Config: `conf/config.json`, `conf/access.json`, `conf/topic_schemas/*.json`

Python style
- Python 3.13
- Type hints for public functions and classes
- Use type aliases for complex types
- Use built-in generics for type hints
- Use `logging.getLogger(__name__)`, not print
- Structured logging: constant message + data in `extra`: `logger.info("Message accepted.", extra={"writer": name})`
- Do not repeat bound request keys (`topic`, `user`, `resource`, `http_method`, or Lambda context) in individual log extras
- `logger.exception()` only inside an `except` block; outside it pass `exc_info=exc` to `logger.error()`
- F-strings in exceptions: `raise ValueError(f"Error {var}")`
- All imports at top of file (never inside functions)
- Apache 2.0 license header in every .py file (including `__init__.py`)
- Docstrings must start with a short summary line
- Follow Ruff's Google docstring convention, including required blank lines after summaries and between sections
- Use single backticks in docstrings (`value`), never double backticks (`` ``value`` ``)
- Do not use `# -----------` separator comments to divide sections
- End all log messages with a period: `logger.info("Message.")`
- Every non-2xx response must produce exactly one log line explaining the cause
- Levels: TRACE payloads, DEBUG steps, INFO request outcomes, WARNING rejected requests, ERROR actionable failures

Patterns
- Reuse existing helpers before adding new abstractions; prefer simple explicit implementations unless current requirements justify generalization
- In topic-based handlers, use `resolve_request_topic(event)` for topic normalization, missing-topic handling, and request-log binding
- `__init__` methods must not raise exceptions; defer validation and connection to first use (lazy init)
- Writers: inherit from `Writer(ABC)`, implement `write(topic, message) -> (bool, str|None)` and `check_health() -> (bool, str)`
- PostgreSQL: `WriterPostgres` and `ReaderPostgres` cache a single connection per instance
- Finish PostgreSQL reader transactions on both success and failure; multi-SELECT responses requiring a consistent snapshot must share one read-only REPEATABLE READ transaction
- Route dispatch via `ROUTE_MAP` dict mapping routes to handler functions in `event_gate_lambda.py` and `event_stats_lambda.py`
- Separate business logic from environment access (env vars, file I/O, network calls)
- No duplicate validation; centralize parsing in one layer where practical
- Prefer bound parameters to duplicated SQL that differs only in values or optional filters
- Preserve existing formatting and conventions
- Keep API Gateway response structure stable: `{"statusCode": int, "headers": {...}, "body": "..."}`
- Keep error response format stable: `{"success": false, "statusCode": int, "errors": [...]}`

Testing
- Mirror src structure: `src/handlers/` -> `tests/unit/handlers/`
- Test modules (`test_*.py`) must not have module-level docstrings
- Unit tests: mock external services via `conftest.py` (Kafka, EventBridge, PostgreSQL, S3)
- Integration tests: call `lambda_handler` directly with real containers (testcontainers-python for Kafka, PostgreSQL, LocalStack)
- No real API/DB calls in unit tests
- Use `mocker.patch("module.dependency")` or `mocker.patch.object(Class, "method")`
- Assert pattern: `assert expected == actual`
- Ruff lint/format applies fully to `src/`; tests receive correctness-only lint (`F,E9,B`), without production formatting, typing, or docstring gates
- Do not mass-format tests or introduce obsolete tool suppression comments
- Keep tests minimal: only the most direct cases per behavior; no exhaustive parametrization, no tests of dataclass defaults, or duplicates of cases covered at another layer
- Do not repeat a unit-covered case in integration tests

Quality gates (run after changes, fix only if below threshold)
- Run all quality gates at once: `make qa`
- Once a quality gate passes, do not re-run it in different scenarios
- CI uses `make -k qa` to collect independent failures; QA never fixes source or rewrites the lock
- Required gates: Ruff lint/security/complexity (maximum 10), production format check, mypy, unit coverage (90% of `src`), Docker/Flyway integrations, and lock consistency
- Use explicit `make lint-fix` / `make format-fix` for fixes; keep justified exceptions narrowly scoped and document complexity follow-ups
- `make audit` runs `uv audit --locked` separately; the PR/weekly CI audit is non-blocking, not a required QA prerequisite

Dependencies
- `pyproject.toml` declares pinned runtime dependencies and a dev group; commit `uv.lock` with dependency changes
- Use uv >=0.13.7,<0.14 (CI/build pin 0.13.9), Python 3.13 from `.python-version`, and `make install` (`uv sync --locked`)
- Run tools with `uv run --locked`; use `make lock` for intentional dependency changes, never `--frozen` to hide a stale lock
- Use source-built `psycopg2` only; compiler/libpq headers and `pg_config` are required (do not add overlapping `psycopg2-binary`)
- Docker generates a temporary locked runtime-only export and uses uv target installation; preserve native Kafka Kerberos/GSSAPI compilation, certificate trust, and Lambda layout

Git workflow
- Do NOT create git commits; committing is the developer's responsibility
