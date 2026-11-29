# Development entry points. CI runs the same targets.
DATABASE_URL ?= postgres://neeko:neeko@localhost:5433/neeko
export DATABASE_URL
export SQLX_OFFLINE ?= true
# Development-only values, the same ones docker-compose.yml gives the server.
DEV_TOKENS ?= producer:dev-producer,worker:dev-worker,admin:dev-admin
DEV_SECRETS_KEY ?= bmVla28tZGV2ZWxvcG1lbnQta2V5LW5vdC1zZWNyZXQ=

.PHONY: db db-down migrate fmt lint test conformance run bench loadtest sqlx-prepare fixtures \
        diagrams sdk-sync example-worker example-producer example-receiver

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

test: migrate  ## cargo test against the docker database + pytest (the SDK's integration
               ## tests start the server binary that `migrate` just built)
	cd server && cargo test --all
	cd sdk/python && NEEKO_REQUIRE_SERVER=1 uv run --quiet pytest -q
	$(MAKE) conformance

conformance: migrate ## the worker conformance suite (tests/conformance) against the Python SDK,
               ## or against the worker in NEEKO_CONFORMANCE_WORKER
	cd sdk/python && NEEKO_REQUIRE_SERVER=1 uv run --quiet pytest -q ../../tests/conformance

run:           ## the server on http://localhost:8080 (development tokens, see README)
	cd server && LOG_FORMAT=pretty BOOTSTRAP_TOKENS=$(DEV_TOKENS) SECRETS_KEY=$(DEV_SECRETS_KEY) \
		cargo run -p neeko -- serve

bench: migrate ## hot-path benchmark (enqueue, claim, ack) against $(DATABASE_URL)
	cd server && cargo run -q --release -p neeko-bench

loadtest:      ## load test against a running server (`docker compose up`); see docs/LOADTEST.md
	cd sdk/python && PYTHONPATH=src uv run --quiet python ../../loadtest/loadtest.py $(LOADTEST_ARGS)

sqlx-prepare:  ## regenerate server/.sqlx after changing any SQL or adding a migration
	@# Queries are checked against a scratch database built straight from the
	@# migration files, so this works before the server (and `neeko migrate`) compiles.
	docker compose exec -T db psql -q -U neeko -d postgres \
		-c "DROP DATABASE IF EXISTS neeko_prepare" -c "CREATE DATABASE neeko_prepare"
	cat server/migrations/*.sql | docker compose exec -T db psql -q -v ON_ERROR_STOP=1 -U neeko -d neeko_prepare
	rm -rf server/.sqlx && mkdir -p server/.sqlx
	cd server && touch crates/neeko-store/src/lib.rs && \
		SQLX_OFFLINE=false SQLX_OFFLINE_DIR=$(CURDIR)/server/.sqlx \
		DATABASE_URL=$(DATABASE_URL)_prepare cargo check -q -p neeko-store
	docker compose exec -T db psql -q -U neeko -d postgres -c "DROP DATABASE neeko_prepare"

fixtures: migrate ## regenerate fixtures/v1/*.json from the server after an intended response change
	cd server && UPDATE_FIXTURES=1 cargo test -q -p neeko-api --test api responses_match_the_shared_fixtures

example-worker:   ## examples/worker.py against http://localhost:8080 (`docker compose up` or `make run`)
	cd sdk/python && PYTHONPATH=src uv run --quiet python ../../examples/worker.py

example-producer: ## examples/producer.py against http://localhost:8080
	cd sdk/python && PYTHONPATH=src uv run --quiet python ../../examples/producer.py

example-receiver: ## examples/receiver_wsgi.py: a webhook receiver on http://localhost:9000
	cd sdk/python && PYTHONPATH=src uv run --quiet python ../../examples/receiver_wsgi.py

diagrams:      ## regenerate docs/architecture.svg and docs/job-states.svg
	python3 docs/tools/render_diagrams.py

sdk-sync:      ## create/refresh the SDK's virtualenv
	cd sdk/python && uv sync --quiet
