# EventGate for Developers

- [Setup](#setup)
- [Commands](#commands)
- [Quality and Test Policy](#quality-and-test-policy)
- [Dependencies and Audit](#dependencies-and-audit)
- [Integration Tests](#integration-tests)
- [Production Packaging](#production-packaging)
- [Logging Conventions](#logging-conventions)

## Setup

Prerequisites:

- Make and [uv](https://docs.astral.sh/uv/getting-started/installation/) **>=0.13.7,<0.14**; CI and Docker pin uv **0.13.9**.
- Python **3.13**, selected by `.python-version`; uv downloads it if needed.
- A C compiler, libpq headers and `pg_config` on `PATH` for source-built `psycopg2`.
- For integrations and full QA: running Docker and Flyway CLI on `PATH`. CI uses Flyway **13.3.0** Community and Java **21**; use Flyway's bundled Java runtime or Java 21.

Install native prerequisites on Ubuntu:

```shell
sudo apt-get update
sudo apt-get install -y build-essential libpq-dev
```

uv-managed Python includes its development headers. If you use a system-installed Python instead, install headers matching that interpreter.

On macOS, with Homebrew installed, install Xcode command-line tools if needed, then expose libpq:

```shell
brew install libpq
export PATH="$(brew --prefix libpq)/bin:$PATH"
```

After checking `pg_config --version`, set up the project:

```shell
git clone https://github.com/AbsaOSS/EventGate.git
cd EventGate
make install
```

Make runs tools through uv, so no environment activation is needed.

## Commands

Run from the repository root. Bare `make` shows the same help as `make help`.

| Command | Purpose |
|---|---|
| `make help` | List available commands |
| `make install` | Synchronize `.venv` with locked runtime and dev dependencies |
| `make qa` | Run lint, format, typing, unit coverage, integrations and lock checks |
| `make lint` | Ruff on `src`, including security/complexity; correctness lint on `tests` |
| `make format` | Check `src` formatting without rewriting it |
| `make typecheck` | Run production-only mypy checks |
| `make unit-test` | Unit tests with at least **90% coverage of `src`** |
| `make integration-test` | Docker-backed tests with Flyway migrations |
| `make lock-check` | Check manifest/lock consistency without rewriting the lock |
| `make audit` | Audit locked runtime and dev dependencies, separately from QA |
| `make lint-fix` | Modify source/tests with safe Ruff fixes |
| `make format-fix` | Reformat `src` only |
| `make fix` | Run lint fixes, then formatting only if lint fixes succeed |
| `make lock` | Resolve dependency declarations and update `uv.lock` |

QA uses locked tools and never rewrites tracked source or `uv.lock`. `make qa` stops on failure; CI uses `make -k qa` to collect independent failures.

## Quality and Test Policy

- Production Ruff targets Python 3.13, 120-character lines, Google-style docstrings, security (`S`) and complexity (`C90`, maximum **10**). Docstring summaries and sections require the appropriate blank lines.
- Tests receive correctness-only lint (`F,E9,B`), not production formatting, annotation, docstring or mypy requirements. Do not mass-format tests. mypy's production settings, including missing-import handling, live in `pyproject.toml`.
- Unit tests mock external services: no real API/database calls. Do not duplicate unit-covered cases in integrations. The **90% unit coverage** threshold is configured in `pyproject.toml`; integration coverage does not replace it.

For a focused test or an HTML coverage report:

```shell
uv run --locked pytest tests/unit/writers/test_writer_kafka.py
uv run --locked pytest tests/unit/ --cov=src --cov-report=term-missing --cov-report=html
```

Open `htmlcov/index.html` for the HTML report.

## Dependencies and Audit

Declare runtime packages in `[project.dependencies]` and dev/test tools in `[dependency-groups.dev]` of `pyproject.toml`. After editing declarations:

```shell
make lock
make install
make qa
```

Commit **`pyproject.toml` and `uv.lock` together**. Runtime versions are exactly pinned: change the pin before regenerating the lock. Dependabot manages uv dependency and pinned CI action updates. Locked commands reject stale metadata; do not substitute `--frozen` for `--locked`.

Run `make audit` to check runtime and development dependencies for known vulnerabilities. Auditing runs separately from required QA and is advisory in CI.

## Integration Tests

Start Docker and ensure `flyway` is available on `PATH`, then run `make integration-test`. Tests create their own PostgreSQL and Kafka containers and apply database migrations; no manual database setup is needed. See [database setup](database/README.md#local-setup) for standalone database development.

## Production Packaging

The [Dockerfile](Dockerfile) builds the ARM64 Python 3.13 Lambda image using locked runtime dependencies, without development tools. Kafka and PostgreSQL drivers build from source. See the Dockerfile for certificate and SASL build arguments.

## Logging Conventions

Use `logging.getLogger(__name__)`. `src/utils/observability.py` installs the AWS Lambda Powertools JSON handler on the root logger, providing Lambda and request context. See [logging and correlation](README.md#logging--correlation) for operational details.

- Use constant messages ending with a period; put variable data in `extra`, e.g. `logger.warning("Request rejected: unknown topic.", extra={"known_topics": sorted(known_topics)})`.
- Do not repeat `topic`, `user`, `resource`, `http_method`, `correlation_id` or Lambda context in `extra`; `bind_request_context()` and `append_request_context()` bind them per request.
- Every non-2xx response has exactly one cause log. `dispatch_request()` emits one `INFO` outcome (`Request completed.`) per request; handlers attach outcome fields with `append_request_context()` instead of emitting their own.
- Every failed request has one aggregated `ERROR`; per-writer details use `WARNING` with `exc_info=True` so errors count failed requests, not individual writers.
- Levels: `TRACE` payloads, `DEBUG` steps, `INFO` outcomes, `WARNING` rejections/soft failures, `ERROR` actionable failures.
- Never log tokens, passwords or full payloads outside `TRACE`. Use `log_payload_at_trace()` for payload redaction and size capping.
- Use `logger.exception()` only inside `except`; elsewhere pass the captured exception as `exc_info=exc`.
- Use millisecond duration keys: `duration_ms`, `writer_duration_ms`, `query_duration_ms`.

Test structured fields rather than formatted strings. Fields bound with `append_request_context()` live on the Powertools formatter, not the `LogRecord`; render the captured record to inspect them:

```python
from src.utils.observability import logger as powertools_logger

payload = json.loads(powertools_logger.registered_formatter.format(caplog.records[-1]))
assert "run-42" == payload["correlation_id"]
```
