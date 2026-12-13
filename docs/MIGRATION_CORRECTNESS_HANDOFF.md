# Migration correctness handoff

Start new work on a branch from current `origin/main`. Prioritize correctness for server database migrations (SQL Server, PostgreSQL, MySQL, and ClickHouse). SQLite remains useful for fixtures and debugging. Use [AGENTS.md](../AGENTS.md) for repository conventions and the issue tracker for current scope.

## Where to look

- Config and setup start in [internal/config](../internal/config), [cmd/dmt](../cmd/dmt), and [internal/tui](../internal/tui). Check both CLI and TUI when changing config load or save behavior.
- Use the [orchestrator flow map](ORCHESTRATOR_FLOW.md) to trace fresh runs, resume, and validation. [Sample row comparison](../internal/orchestrator/validation/sample_row.go) handles engine-specific value representations.
- [Transfer routing](../internal/transfer/transfer.go) selects the pagination and replay path. [Generic driver strategies](../internal/driver/generic), [DDL planning](../internal/smtddl), and [drift detection](../internal/drift) determine what reaches the target. See [restartability](RESTARTABILITY.md) for checkpoint and recovery behavior.

## Merged work and coverage

| PR | Behavior and evidence |
| --- | --- |
| [#745](https://github.com/johndauphine/dmt/pull/745) | Strict config loading before writes, consistent fresh and resumed sample validation, and Windows CI/cache hardening. |
| [#748](https://github.com/johndauphine/dmt/pull/748) | PostgreSQL-to-SQLite sampling accepts mapped boolean and numeric values. A disposable live migration passed, and a deliberate value change failed validation. The SQLite precision and TEXT follow-ups landed in #764 and #765. |
| [#758](https://github.com/johndauphine/dmt/pull/758) | Fixed binary NULL/empty handling, boolean writes and sample lookups, ClickHouse string and decimal transfers, and MySQL decimal DDL and evolution. The committed live fixture checks six directions among PostgreSQL, MySQL, and ClickHouse, including deliberate mismatches and loss rejection before target changes. SQL Server is covered separately by the repository integration workflows. |
| [#762](https://github.com/johndauphine/dmt/pull/762) | MySQL boolean checkpoints stay source-typed. Interrupted live runs resumed into PostgreSQL BOOLEAN and SMALLINT after expiring the disposable lease. Live MySQL-to-ClickHouse migrations verified one-row chunks for text, exact decimal, and composite keys. Automated tests cover PostgreSQL cleanup bounds and unsafe ClickHouse resume. |
| [#764](https://github.com/johndauphine/dmt/pull/764) | Closes #749. PostgreSQL-to-SQLite sampling compares integral REAL values by their exact integer value, so 9223372036854775808 (stored as 2^63) passes and 9223372036854776000 reports the loss. Fractional REALs keep the shortest round-trip spelling. Tests store values in real SQLite columns and compare row digests. |
| [#765](https://github.com/johndauphine/dmt/pull/765) | Closes #750. Sampling fetches both rows before hashing and normalizes each value against its peer. When SQLite returns TEXT, NUMERIC values compare as exact text (`12.3400` matches only `12.3400`). INTEGER and REAL storage keep exact numeric comparison, and BLOB is never treated as a decimal. Known gap: a fractional REAL whose source spells the double's full exact value (17+ significant digits) still reports a mismatch. |
| [#772](https://github.com/johndauphine/dmt/pull/772) | Closes #767. PostgreSQL `uuid` writes into SQL Server `uniqueidentifier` through bulk copy, for both direct loads and upsert staging. Text UUIDs are converted to SQL Server's mixed-endian wire bytes, and a malformed value names its column. Sampling formats target GUIDs as text before comparing. Verified live in both directions. |
| [#773](https://github.com/johndauphine/dmt/pull/773) | Closes #770. `drop_recreate` renders every table's CREATE TABLE (through the `driver.CreateTablePlanner` capability) before dropping anything. A type the target cannot represent, such as PostgreSQL `interval` into SQL Server, stops the run with the target unchanged, lists every affected table, and exits 3. The exit-code classifier no longer reads "dialect" as a network dial error. |
| [#774](https://github.com/johndauphine/dmt/pull/774) | Closes #769. SQL Server and PostgreSQL `time` values compare by time of day: go-mssqldb returns a `time.Time` on 0001-01-01 while pgx returns text. SQL Server temporal values sent to PostgreSQL compare at microseconds, the precision PostgreSQL stores, and the reverse direction compares exactly. A 1 µs change on PostgreSQL or a 100 ns change on SQL Server still fails validation. |
| [#775](https://github.com/johndauphine/dmt/pull/775) | Closes #768. The SQL Server reader passes `DATETIME_PRECISION` (`datetime_precision_in_describe`) to SMT. Targets keep the declared precision, and before any data moves SMT warns that `datetime2(7)`, `datetimeoffset(7)` and `time(7)` are clamped to precision 6 on PostgreSQL. `datetime` now creates `timestamp(3)` or `DATETIME2(3)` with no value loss, and `time(7)` into MySQL creates `TIME(6)` instead of `TIME`. |
| [#777](https://github.com/johndauphine/dmt/pull/777) | Closes #771. Before `drop_recreate` creates tables on SQL Server or MySQL, each unconstrained PostgreSQL `numeric` column is scanned once (`driver.DecimalProfiler`, catalog `decimal_max_scale` / `decimal_max_integer_digits`) and sized to fit its data, staying as close to the default `DECIMAL(38,18)` / `DECIMAL(65,30)` as it can. When no DECIMAL can hold a column, the run stops before changing the target (exit 3). SQL Server ↔ PostgreSQL sampling compares decimals by exact value. Known gap: a column added or retyped later by schema evolution is not scanned and still gets the default (#778). |

A live SQL Server 2022 and PostgreSQL 16 probe with one table per type now passes sample validation for all 27 SQL Server types going to PostgreSQL and SQL Server, and for 16 PostgreSQL types going to SQL Server. PostgreSQL `interval` was left out of the reverse run because it now stops before changing the target (#773). Since #777 the reverse run includes unconstrained `numeric` and passes 17 types.

Eligible MySQL keys retain tuple pagination into ClickHouse, but partial tuple replay is rejected before target mutation because duplicate-safe replay is unavailable. Use a fresh migration with a disposable target when reproducing this case. Single-row chunks exercise cursor boundaries. They provide no throughput measurement.

## Focused verification

```sh
go test -short ./internal/config ./internal/driver ./internal/driver/generic ./internal/orchestrator/... ./internal/transfer ./cmd/dmt
go test -short ./internal/transfer -run '^TestExecuteMySQLClickHouse' -count=1
```

For live checks, use isolated local services or containers and fixtures you can discard. The [fixtures guide](FIXTURES.md) and [Makefile](../Makefile) describe the test services, including setup and teardown. With the repository's disposable PostgreSQL test service on loopback port 5432, run the cleanup test below. `PG_REQUIRED=1` makes an unreachable database fail the test.

```sh
PG_REQUIRED=1 go test ./internal/transfer -run '^TestExecuteMySQLBooleanResumeCleanupPostgres$' -count=1
```

With Bash, Go, and the `psql`, `mysql`, and `clickhouse-client` clients installed, point the [cross-engine fixture](../scripts/integration-test-sample-cross-engine.sh) at disposable PostgreSQL, MySQL, and ClickHouse services on loopback. The script header lists endpoint overrides and password environment variables. The fixture needs create/drop privileges on its generated databases. It uses temporary state and cleans up its databases on exit.

```sh
make build
bash scripts/integration-test-sample-cross-engine.sh
```

The [hosted integration workflow](../.github/workflows/integration.yml) covers PostgreSQL cleanup, SQL Server-to-PostgreSQL, and SQLite-to-SQLite. Use native Windows for file sharing or read-only cleanup checks. To reproduce interruption manually, use a dedicated config, state directory, and disposable target. Wait for a durable checkpoint before stopping DMT, follow the [resume runbook](RUNBOOK.md), and query the target independently for exact values and duplicate or missing keys.

## Engine matrix epic

Start with epic [#795](https://github.com/johndauphine/dmt/issues/795). The [engine matrix probe](MATRIX_PROBE.md) migrates one table per source type between every pair of server engines and checks every value independently of dmt's validation. Its first run is triaged in [MATRIX_PROBE_TRIAGE.md](MATRIX_PROBE_TRIAGE.md) into issues #780–#794, listed in the epic in suggested work order. Rerun the affected cells with `make matrix-probe-up` and `go run ./tools/matrixprobe -sources <src> -targets <dst> -tables <t_name>` to confirm a fix, and a full `make matrix-probe` before closing the epic.

## Deferred issues

- [#778](https://github.com/johndauphine/dmt/issues/778) Schema evolution adds or retypes unconstrained PostgreSQL `numeric` columns on SQL Server or MySQL with the default `DECIMAL(38,18)` / `DECIMAL(65,30)` instead of sizing them from the data as #777 does at table creation, so values that don't fit still fail mid-transfer.
- [#759](https://github.com/johndauphine/dmt/issues/759) Native Windows tests can fail cleaning up a read-only schema-evolution audit file. Not reproduced on Windows 11 ARM64 with Go 1.25.7 or 1.26.2, as SYSTEM or an interactive user, or with temp on a Parallels shared folder (see the issue comment). The hosted Windows CI job does not run `./internal/orchestrator/schemaevolution`. Needs the original failing test, error text, Go version, account, and filesystem before a fix.
