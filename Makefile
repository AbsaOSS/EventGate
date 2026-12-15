.DEFAULT_GOAL := help

# Clear inherited index environment settings; user-level uv configuration can still apply.
export UV_INDEX :=
export UV_EXTRA_INDEX_URL :=
export UV_DEFAULT_INDEX := https://pypi.org/simple

.PHONY: help install lock lock-check lint lint-fix format format-fix fix typecheck unit-test integration-test qa audit

help: ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | sed 's/:[^#]*## / - /' | sort

install: ## Synchronize locked development dependencies
	uv sync --locked

lock: ## Update the dependency lockfile explicitly
	uv lock

lock-check: ## Reject a missing or stale lockfile
	uv lock --check

lint: ## Lint production code and check test correctness
	uv run --locked ruff check src
	uv run --locked ruff check tests --select F,E9,B

lint-fix: ## Apply safe lint fixes explicitly
	uv run --locked ruff check src --fix
	uv run --locked ruff check tests --select F,E9,B --fix

format: ## Check production formatting without changing files
	uv run --locked ruff format --check src

format-fix: ## Format production code explicitly
	uv run --locked ruff format src

fix: ## Apply safe lint fixes, then formatting
	$(MAKE) lint-fix
	$(MAKE) format-fix

typecheck: ## Check production types
	uv run --locked mypy .

unit-test: ## Run unit tests with at least 90% source coverage
	uv run --locked pytest tests/unit/ --cov=src --cov-report=term-missing

integration-test: ## Run Docker/Flyway integration tests
	uv run --locked pytest tests/integration/ -v --tb=short --log-cli-level=INFO

qa: lint format typecheck unit-test integration-test lock-check ## Run all required quality gates

audit: ## Audit locked dependencies separately from required QA
	uv audit --locked
