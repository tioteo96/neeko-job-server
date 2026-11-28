# Development entry points. CI runs the same targets.
DATABASE_URL ?= postgres://neeko:neeko@localhost:5433/neeko
export DATABASE_URL
export SQLX_OFFLINE ?= true

.PHONY: db db-down migrate fmt lint test run diagrams sdk-sync

db:            ## PostgreSQL 16 in docker on localhost:5433
	docker compose up -d --wait db

db-down:       ## stop and remove the database container and its volume
	docker compose down -v

migrate:       ## apply server/migrations to $(DATABASE_URL)
	cd server && cargo run -q -p neeko -- migrate

fmt:           ## format Rust
	cd server && cargo fmt --all

lint:          ## fmt check + clippy -D warnings + ruff + mypy
	cd server && cargo fmt --all --check
	cd server && cargo clippy --all-targets --all-features -- -D warnings
	cd sdk/python && uv run --quiet ruff check .
	cd sdk/python && uv run --quiet mypy .

test: migrate  ## cargo test against the docker database + pytest
	cd server && cargo test --all
	cd sdk/python && uv run --quiet pytest -q

run:           ## the server on http://localhost:8080
	cd server && LOG_FORMAT=pretty cargo run -p neeko -- serve

diagrams:      ## regenerate docs/architecture.svg and docs/job-states.svg
	python3 docs/tools/render_diagrams.py

sdk-sync:      ## create/refresh the SDK's virtualenv
	cd sdk/python && uv sync --quiet
