# Engine matrix probe

The engine matrix probe migrates one table per source type between every pair of server engines with dmt: SQL Server, PostgreSQL, MySQL and ClickHouse, including each engine to itself. It then reads both sides and compares every value with its own rules, separately from dmt's sample validation, so a blind spot in dmt's validator can't hide a loss. The report shows what each type became on each target and how it fared.

The probe finds correctness problems; it doesn't measure speed. Each table holds a few rows of edge values.

## Run it

Start the disposable servers, build dmt, and run the probe from the repository root:

```sh
make matrix-probe-up
make build
go run ./tools/matrixprobe
make matrix-probe-down
```

`make matrix-probe` builds dmt and runs the probe in one step. The SQL Server container can take a minute to accept connections; the probe waits for it.

The containers listen on loopback ports that don't collide with the test or bench containers: SQL Server 14331, PostgreSQL 54321, MySQL 33061 and ClickHouse 19001. They keep no volumes. The MySQL container enables `local_infile`, so dmt's `LOAD DATA` bulk path is exercised. To use other servers, set `MATRIX_PROBE_<ENGINE>_HOST`, `_PORT`, `_USER` and `_PASSWORD`, for example `MATRIX_PROBE_MYSQL_PORT=3306`. PostgreSQL must be version 13 or later, since the probe drops its databases with `WITH (FORCE)`. The probe creates and drops databases named `matrixprobe_*`, so point it only at servers you can discard.

Useful flags:

| Flag | Default | Effect |
| --- | --- | --- |
| `-sources`, `-targets` | all four engines | Comma-separated engines to migrate from and to. |
| `-tables` | all | Only these probe tables, such as `t_time,t_uuid`. |
| `-same-engine` | `true` | Also migrate each engine to itself. |
| `-out` | `matrix-probe-out` | Where the report, generated dmt configs and dmt logs go. |
| `-keep` | `false` | Keep the probe databases afterwards, for inspection. |
| `-dmt` | `./dmt` | The dmt binary to run. |

## How it works

For each source engine the probe builds a database from that engine's catalog in [tools/matrixprobe/catalogs](../tools/matrixprobe/catalogs). For each target it runs `dmt run` with `drop_recreate` and sample validation over all the probe tables. If that run stops before validation, one type has blocked the others (for example, a type the target can't represent stops the whole run before any change), so the probe runs each table alone instead. It then reads every row from both sides through the database drivers and compares them by the catalog's `kind`:

| Kind | Compared as |
| --- | --- |
| `int`, `decimal` | Exact value; trailing zeros don't matter, and a decimal stored as a float doesn't match. |
| `float`, `real` | Double or single precision; a `real` widened to a double still matches. |
| `bool`, `text`, `bytes` | Truth value, exact characters including padding, exact bytes. |
| `date`, `time`, `timestamp` | Calendar date, signed duration (MySQL `TIME` passes 24 hours), wall clock. |
| `timestamptz` | The instant, in UTC. |
| `uuid`, `json` | Lowercase UUID text (SQL Server bytes are mixed-endian), JSON re-encoded with sorted keys. |
| `other` | The text the drivers return. |

The probe and dmt use the same Go drivers, so a driver that changes a value on read, such as go-mssqldb reading `datetime` to the millisecond, changes it on both sides and the probe can't see it.

## Limits

- The probe runs the dmt binary named by `-dmt` (default `./dmt`). Run `make build` after every change to dmt, or the probe checks the old binary. `make matrix-probe` builds first.
- Run it from the repository root: `-catalogs` and `-dmt` default to relative paths.
- Kind `other` compares driver text, so a type whose drivers return different shapes for the same value can show a mismatch that isn't one. ClickHouse `Array(Int32)` → PostgreSQL `integer[]` is the known case (`[1 2 3]` against `{1,2,3}`); check the target directly before filing.
- dmt's sample validation logs only row digests, such as `PK [2] row digests differ`. Find the row's values in the catalog, or read both databases with `-keep`, to see what differs.
- When dmt fails a table partway, the rows already loaded may or may not remain, so the diff shown for a `transfer failed` result can vary between runs. The outcome itself is stable.
- Five or so rows per type find mapping and value-handling bugs. They don't exercise chunk boundaries, parallel readers, resume or upsert.

## Outcomes

From most to least severe:

| Outcome | Meaning |
| --- | --- |
| silent loss | The target holds different values, and dmt's sample validation reported success. |
| unvalidated mismatch | The target holds different values, and dmt didn't sample the table. |
| transfer failed | dmt reported the table failed during transfer, or rows are missing. Rows loaded before the failure can remain, and whether they do can vary between runs. |
| not created | dmt failed without creating the table and without saying it stopped before changing the target. |
| caught mismatch | The target holds different values, and dmt's sample validation reported it. |
| false failure | The target holds the source's values, but dmt's sample validation reported a mismatch. |
| unvalidated | Values match, but dmt reported no sample verdict. |
| harness error | The probe couldn't read one side. |
| refused | dmt stopped before changing the target, as designed for a type the target can't hold. |
| pass | Every value matched, and dmt's sample validation agreed. |

Some differences are deliberate, such as SQL Server's 7th fractional digit going to PostgreSQL's microseconds. The probe reports them like any other difference; record the accepted ones in the triage, not in the probe.

## Reports

The probe writes `matrix-report.md` and `matrix-report.json` to the output directory. The Markdown report has a summary matrix, the findings for each direction with the first differing value or dmt's error, and a table of what each source type became on every target. The JSON report holds every result, including all differing rows. Each dmt run's config and log are kept under `runs/` for diagnosis.

## Add a type

Add an entry to the source engine's catalog:

```yaml
- {name: t_smallmoney, type: smallmoney, kind: decimal, values: ["12.34", "-214748.3648", "NULL"]}
```

- `name` must match `t_[a-z0-9_]+`, so it reads the same on every engine.
- `type` is the source column type. On ClickHouse, give the full type. Use the plain type without a NULL row; `Nullable()` is covered by the `t_nullable_*` tables alone, so a problem with the wrapper can't hide how the inner type migrates.
- `values` are SQL literals, one row each, with ids starting at 1. Include `NULL` where the type allows it.
- `setup` statements at the top of a catalog run first, for types that need them, such as a PostgreSQL enum.

`go test ./tools/matrixprobe` checks that every catalog loads.
