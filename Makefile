.PHONY: build clean test test-short test-coverage run install check setup-hooks \
        matrix-probe-up matrix-probe-down matrix-probe \
        load-fixture-pgbench load-fixture-so2010-minimal \
        load-fixture-so2010-minimal-mssql load-fixture-so2010-minimal-pg \
        load-fixture-so2010-minimal-mysql test-fixtures-load \
        integration-test integration-test-schema-evolution \
        integration-test-daily-driver integration-test-schema-contracts-mssql-pg \
        integration-test-sqlite integration-test-schema-contracts-sqlite \
        integration-test-pair

# Build variables
BINARY_NAME=dmt
VERSION?=$(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
BUILD_TIME=$(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
LDFLAGS=-ldflags "-s -w -X github.com/johndauphine/dmt/v5/internal/version.Version=$(VERSION)"

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod

all: build

build:
	$(GOBUILD) $(LDFLAGS) -o $(BINARY_NAME) ./cmd/dmt

build-linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GOBUILD) $(LDFLAGS) -o $(BINARY_NAME)-linux-amd64 ./cmd/dmt

build-darwin:
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 $(GOBUILD) $(LDFLAGS) -o $(BINARY_NAME)-darwin-amd64 ./cmd/dmt
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 $(GOBUILD) $(LDFLAGS) -o $(BINARY_NAME)-darwin-arm64 ./cmd/dmt

build-windows:
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 $(GOBUILD) $(LDFLAGS) -o $(BINARY_NAME)-windows-amd64.exe ./cmd/dmt

build-all: build-linux build-darwin build-windows

clean:
	rm -f $(BINARY_NAME)
	rm -f $(BINARY_NAME)-*

test:
	$(GOTEST) -v ./...

test-short:
	$(GOTEST) ./... -short

test-coverage:
	$(GOTEST) ./... -coverprofile=coverage.out
	$(GOCMD) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

deps:
	$(GOMOD) download
	$(GOMOD) tidy

install: build
	cp $(BINARY_NAME) $(GOPATH)/bin/

run: build
	./$(BINARY_NAME) run --config config.yaml

# Development helpers
fmt:
	$(GOCMD) fmt ./...

lint:
	golangci-lint run

# Docker test/bench databases
# IMPORTANT (Docker Desktop on macOS/Windows): Use named volumes, not bind mounts.
# Named volumes use VM-internal ext4 (~4.5 GB/s writes).
# Bind mounts go through VirtioFS (~1.5 GB/s) — 3x slower, kills throughput.
# On native Linux, bind mounts use host ext4/xfs directly and don't have this penalty.
# To remove named volumes: docker volume rm mssql-test-data pg-test-data mssql-bench-data pg-bench-data

# Engine-matrix probe (docs/MATRIX_PROBE.md): disposable servers on ports
# that cannot collide with the test or bench containers, no volumes.
# MySQL enables local_infile so dmt's LOAD DATA bulk path is exercised.
matrix-probe-up:
	docker run -d --rm --name matrixprobe-mssql \
		-e 'ACCEPT_EULA=Y' -e 'MSSQL_SA_PASSWORD=TestPass2024' \
		-p 127.0.0.1:14331:1433 mcr.microsoft.com/mssql/server:2022-latest
	docker run -d --rm --name matrixprobe-pg \
		-e 'POSTGRES_PASSWORD=TestPass2024' \
		-p 127.0.0.1:54321:5432 postgres:16-alpine
	docker run -d --rm --name matrixprobe-mysql \
		-e 'MYSQL_ROOT_PASSWORD=TestPass2024' \
		-p 127.0.0.1:33061:3306 mysql:8.0 --local-infile=1 --skip-log-bin
	docker run -d --rm --name matrixprobe-clickhouse \
		-e 'CLICKHOUSE_PASSWORD=TestPass2024' \
		-p 127.0.0.1:19001:9000 clickhouse/clickhouse-server:24.8

matrix-probe-down:
	docker rm -f matrixprobe-mssql matrixprobe-pg matrixprobe-mysql matrixprobe-clickhouse 2>/dev/null || true

# Run the probe against those servers; the report lands in matrix-probe-out/.
matrix-probe: build
	go run ./tools/matrixprobe

# ClickHouse test server for the catalog-engine integration tests
# (internal/driver/generic/clickhouse_integration_test.go).
clickhouse-test-up:
	docker run -d --name clickhouse-test \
		-e 'CLICKHOUSE_PASSWORD=TestPass2024' \
		-p 8123:8123 -p 9000:9000 \
		clickhouse/clickhouse-server:24.8

clickhouse-test-down:
	docker rm -f clickhouse-test

test-dbs-up:
	docker run -d --name mssql-test \
		--user root \
		-e 'ACCEPT_EULA=Y' \
		-e 'SA_PASSWORD=TestPass2024' \
		-v mssql-test-data:/var/opt/mssql \
		-p 1433:1433 \
		mcr.microsoft.com/mssql/server:2022-latest
	docker run -d --name pg-test \
		-e 'POSTGRES_PASSWORD=TestPass2024' \
		-v pg-test-data:/var/lib/postgresql/data \
		-p 5432:5432 \
		postgres:16-alpine

# Performance-tuned containers for benchmarking (NOT production-safe: fsync=off)
# Tuned for 8GB Docker RAM (proven optimal on M5 Pro/24GB, same principle here):
#   MSSQL: 4GB buffer pool — matches M5 Pro sweet spot
#   PostgreSQL: 1GB shared_buffers + aggressive WAL settings
#   ~3GB headroom for container OS, WAL files, page cache
# Host retains remaining RAM for DMT pipeline buffers + OS
bench-dbs-up:
	docker run -d --name mssql-bench \
		--user root \
		-e 'ACCEPT_EULA=Y' \
		-e 'SA_PASSWORD=TestPass2024' \
		-e 'MSSQL_MEMORY_LIMIT_MB=4096' \
		-v mssql-bench-data:/var/opt/mssql \
		-p 1433:1433 \
		mcr.microsoft.com/mssql/server:2022-latest
	docker run -d --name pg-bench \
		-e 'POSTGRES_PASSWORD=TestPass2024' \
		-v pg-bench-data:/var/lib/postgresql/data \
		--shm-size=2g \
		-p 5432:5432 \
		postgres:16-alpine \
		-c shared_buffers=1GB \
		-c effective_cache_size=4GB \
		-c work_mem=256MB \
		-c maintenance_work_mem=512MB \
		-c wal_buffers=64MB \
		-c max_wal_size=4GB \
		-c min_wal_size=1GB \
		-c checkpoint_completion_target=0.9 \
		-c checkpoint_timeout=30min \
		-c wal_level=minimal \
		-c max_wal_senders=0 \
		-c synchronous_commit=off \
		-c fsync=off \
		-c max_connections=200 \
		-c random_page_cost=1.1 \
		-c effective_io_concurrency=200 \
		-c huge_pages=off

test-dbs-down:
	docker rm -f mssql-test pg-test 2>/dev/null || true

# Second MSSQL instance for MSSQL→MSSQL testing (port 1434)
mssql-target-up:
	docker run -d --name mssql-target \
		--user root \
		-e 'ACCEPT_EULA=Y' \
		-e 'SA_PASSWORD=TestPass2024' \
		-e 'MSSQL_MEMORY_LIMIT_MB=4096' \
		-v mssql-target-data:/var/opt/mssql \
		-p 1434:1433 \
		mcr.microsoft.com/mssql/server:2022-latest

mssql-target-down:
	docker rm -f mssql-target 2>/dev/null || true

# MySQL instance for cross-engine testing (port 3306)
mysql-bench-up:
	docker run -d --name mysql-bench \
		-e 'MYSQL_ROOT_PASSWORD=TestPass2024' \
		-v mysql-bench-data:/var/lib/mysql \
		--shm-size=1g \
		-p 3306:3306 \
		mysql:8.0 \
		--innodb-buffer-pool-size=256M \
		--innodb-redo-log-capacity=256M \
		--innodb-flush-log-at-trx-commit=0 \
		--innodb-flush-method=O_DIRECT \
		--innodb-doublewrite=0 \
		--max-connections=200 \
		--skip-log-bin

mysql-bench-down:
	docker rm -f mysql-bench 2>/dev/null || true

# All bench containers (MSSQL source + PG + MSSQL target + MySQL)
bench-all-up: bench-dbs-up mssql-target-up mysql-bench-up
bench-all-down: bench-dbs-down mssql-target-down mysql-bench-down

bench-dbs-down:
	docker rm -f mssql-bench pg-bench 2>/dev/null || true

# ----------------------------------------------------------------------
# Fixture loaders (#178)
# ----------------------------------------------------------------------
# CI-friendly fixtures that populate the running test/bench containers
# with reproducible data. Each loader is idempotent (drops+recreates)
# and completes in seconds. See docs/FIXTURES.md for the full inventory
# (including the full SO2010/SO2013/WWI .bak procedures that aren't
# scriptable here without large downloads).

# pgbench: scale-1 PostgreSQL TPC-B-like fixture (~16 MB, <1 s to load).
# Override scale with FIXTURE_SCALE=10 etc. Targets pg-test by default,
# falls back to pg-bench.
load-fixture-pgbench:
	./scripts/load-fixture-pgbench.sh

# SO2010-minimal: synthesized DDL + tiny seed for the StackOverflow2010
# schema (47 rows across 9 tables). Covers the type-mapping surface
# without the 10 GB .bak download. Per-source variants (#291) let the
# cross-engine integration matrix exercise each engine as the source
# side: see scripts/fixtures/so2010-minimal{,-pg,-mysql,-sqlite}.sql.
#
# The bare `load-fixture-so2010-minimal` target keeps the historical
# mssql-default behavior so existing callers (docs/FIXTURES.md, dev
# scripts) don't break.
load-fixture-so2010-minimal: load-fixture-so2010-minimal-mssql

load-fixture-so2010-minimal-mssql:
	./scripts/load-fixture-so2010-minimal.sh --source mssql

# Requires a running pg-test or pg-bench container (make test-dbs-up
# or make bench-dbs-up). The loader drops + recreates the fixture DB
# `so2010_minimal_src` before loading so re-runs are hermetic.
load-fixture-so2010-minimal-pg:
	./scripts/load-fixture-so2010-minimal.sh --source pg

# Requires a running mysql-bench container (make mysql-bench-up). The
# fixture SQL creates `so2010_minimal_src` itself, then USEs it.
load-fixture-so2010-minimal-mysql:
	./scripts/load-fixture-so2010-minimal.sh --source mysql

# Convenience: load every CI-friendly fixture in one shot. SO2013 and
# WWI are explicitly excluded — they require a manual .bak restore;
# see docs/FIXTURES.md for the procedure.
test-fixtures-load: load-fixture-pgbench load-fixture-so2010-minimal
	@echo ""
	@echo "All CI-friendly fixtures loaded."
	@echo "For full SO2010/SO2013/WWI bench fixtures, see docs/FIXTURES.md"

# integration-test runs the mssql → postgres migration end-to-end against
# real DB containers (#230). Used by .github/workflows/integration.yml and
# also invokable locally for repro:
#
#   make build && make test-dbs-up
#   ./scripts/load-fixture-so2010-minimal.sh
#   make integration-test
#
# Expects:
#   - dmt binary built (./dmt) — make depends on `build`
#   - MSSQL_PASSWORD / PG_PASSWORD env vars (default TestPass2024 for both)
#   - StackOverflow2010Minimal already loaded in the MSSQL container
#   - PG container reachable at localhost:5432
integration-test: build
	./scripts/integration-test.sh

# integration-test-schema-evolution proves added-column schema evolution
# end-to-end for mssql → postgres (#306). It performs a baseline
# drop_recreate run, mutates the MSSQL source schema, then runs upsert
# with migration.schema_evolution.added_column=auto and asserts the new
# column value reaches PostgreSQL.
#
#   make build && make test-dbs-up
#   make integration-test-schema-evolution
#
# Expects:
#   - dmt binary built (./dmt) — make depends on `build`
#   - CI: sqlcmd/psql on PATH and services on localhost:1433/5432
#   - Local: running mssql-test/pg-test or mssql-bench/pg-bench containers
integration-test-schema-evolution: build
	./scripts/integration-test-schema-evolution.sh

# integration-test-schema-contracts-mssql-pg proves DLT-style
# migration.schema_contract evolution end-to-end against real MSSQL and
# PostgreSQL containers: added columns, safe type widening, and nullability
# relaxation.
#
#   make build && make test-dbs-up
#   make integration-test-schema-contracts-mssql-pg
#
# Expects:
#   - dmt binary built (./dmt) - make depends on `build`
#   - CI: sqlcmd/psql on PATH and services on localhost:1433/5432
#   - Local: running mssql-test/pg-test or mssql-bench/pg-bench containers
integration-test-schema-contracts-mssql-pg: build
	./scripts/integration-test-schema-contracts-mssql-pg.sh

# integration-test-daily-driver proves the documented daily workflow (#304):
# baseline drop_recreate seeds date-column watermarks, a follow-up upsert
# transfers one changed row, and an unchanged follow-up transfers zero rows.
#
#   make build && make test-dbs-up
#   make integration-test-daily-driver
#
# Expects:
#   - dmt binary built (./dmt) — make depends on `build`
#   - CI: sqlcmd/psql on PATH and services on localhost:1433/5432
#   - Local: running mssql-test/pg-test or mssql-bench/pg-bench containers
integration-test-daily-driver: build
	./scripts/integration-test-daily-driver.sh

# integration-test-pair runs any of the 12 cross-engine directed pairs
# from the nightly matrix (#291), end-to-end against real DB containers.
# Pair name is required; engines: mssql|pg|mysql|sqlite (same-engine
# pairs are out of scope — the matrix only covers cross-engine combos).
#
# Examples:
#   make integration-test-pair PAIR=mssql-mysql
#   make integration-test-pair PAIR=pg-sqlite
#
# Expects:
#   - dmt binary built (./dmt) — make depends on `build`
#   - whatever service containers the pair needs running locally:
#       mssql pairs:  make test-dbs-up
#       pg pairs:     make test-dbs-up
#       mysql pairs:  make mysql-bench-up
#       sqlite pairs: no container needed
#   - Per-engine clients on PATH: sqlcmd, psql, mysql, sqlite3
integration-test-pair: build
	@if [ -z "$(PAIR)" ]; then \
		echo "ERROR: PAIR is required, e.g. make integration-test-pair PAIR=mssql-mysql" >&2; \
		exit 2; \
	fi
	./scripts/integration-test-pair.sh --pair "$(PAIR)"

# integration-test-sqlite runs the sqlite → sqlite migration end-to-end.
# No service containers, no client tools beyond the sqlite3 CLI — finishes
# in seconds. Used by .github/workflows/integration.yml's sqlite job and
# invokable locally:
#
#   make build && make integration-test-sqlite
#
# Expects:
#   - dmt binary built (./dmt) — make depends on `build`
#   - sqlite3 CLI on PATH (preinstalled on ubuntu-latest GHA runners and
#     macOS; install with `apt-get install sqlite3` on bare Linux)
integration-test-sqlite: build
	./scripts/integration-test-sqlite.sh

# integration-test-schema-contracts-sqlite runs a fast SQLite-only matrix for
# DLT-style migration.schema_contract behavior: table/column evolve,
# column freeze/discard modes, and data_type freeze/discard_value.
#
#   make build && make integration-test-schema-contracts-sqlite
#
# Expects:
#   - dmt binary built (./dmt) - make depends on `build`
#   - sqlite3 CLI on PATH
integration-test-schema-contracts-sqlite: build
	./scripts/integration-test-schema-contracts-sqlite.sh

# Pre-commit hooks
setup-hooks:
	git config core.hooksPath .githooks
	chmod +x .githooks/pre-commit
	@echo "Git hooks configured to use .githooks directory"

# Run all checks (useful for CI)
check: fmt test
	@echo "All checks passed"
