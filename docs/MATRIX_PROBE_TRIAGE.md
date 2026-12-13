# Engine matrix probe: triage of the first run

The first full run of `tools/matrixprobe` (#779, 2026-12-12) covered 16 directions and 472 type migrations: 317 passed and 155 did not. This page groups those 155 by root cause, one issue per group, under epic #795. Directions are written source → target. `ms` is SQL Server, `pg` PostgreSQL, `my` MySQL and `ch` ClickHouse.

## Baseline

Results of the first run, at commit `48d6abb7`: passes out of types for each direction, with the other outcomes. Compare a later full run against this table; any cell that loses passes is a regression.

| source \ target | mssql | postgres | mysql | clickhouse |
| --- | --- | --- | --- | --- |
| **mssql** | 31/33<br>2 silent loss | 28/33<br>5 silent loss | 17/33<br>5 transfer failed, 4 caught mismatch, 7 false failure | 14/33<br>7 transfer failed, 12 caught mismatch |
| **postgres** | 21/26<br>2 transfer failed, 3 refused | 21/26<br>1 transfer failed, 1 false failure, 3 refused | 13/26<br>4 transfer failed, 2 caught mismatch, 4 false failure, 3 refused | 14/26<br>8 caught mismatch, 4 refused |
| **mysql** | 20/32<br>1 silent loss, 4 transfer failed, 2 caught mismatch, 4 false failure, 1 refused | 23/32<br>2 transfer failed, 1 caught mismatch, 5 false failure, 1 refused | 28/32<br>3 transfer failed, 1 refused | 22/32<br>1 transfer failed, 7 caught mismatch, 2 refused |
| **clickhouse** | 10/27<br>7 transfer failed, 10 refused | 22/27<br>2 transfer failed, 2 caught mismatch, 1 false failure | 18/27<br>1 false failure, 8 refused | 15/27<br>2 caught mismatch, 10 refused |

Severity, from worst:

- **P0, wrong data reported as correct:** sample validation passes, or nothing checks.
- **P1, the table fails, or migration of a whole type class is impossible:** includes same-engine failures and refusals.
- **P2, wrong data, but validation catches it.**
- **P3, validation fails on correct data:** this blocks users and teaches them to ignore validation.

## Accepted, no issue

| Results | Why |
| --- | --- |
| ms → pg `time(7)`, `datetime2(7)`, `datetimeoffset(7)` keep 6 fractional digits (3 silent losses) | PostgreSQL stores microseconds. #768 decided to warn and compare at microseconds. |
| ms → my `time(7)`, `datetime2(7)` keep 6 digits (2 caught mismatches) | Same limit as above. MySQL's validation compares at full precision, while ms → pg compares at microseconds. Issue 15 (#794) aligns them. |
| Values outside a target type's range: `0001-01-01` and `1000-01-01` → ClickHouse `Date32`/`DateTime`; `1900` → ClickHouse `DateTime` | ClickHouse can't store them. Validation catches them today. Issue 9 (#788) turns them into a refusal before any change. |

## Issues

### P0: silent loss

**1. (#780) Empty binary values become NULL through SQL Server.** 3 silent losses.
- ms → ms and ms → pg: `varbinary(max)` and `image`. ms → ms `0x` comes back NULL.
- my → ms: `varbinary(16)`.
- pg → ms `bytea` keeps the empty value, so some paths are already correct.
- Lead: `internal/driver/generic/dialect.go:396` already keeps empty bytes for MySQL → PostgreSQL. Find where the SQL Server reader and the bulk-copy writer collapse a zero-length slice into nil.
- Done when: an empty binary value round-trips unchanged in every direction that involves SQL Server, and sample validation catches nil-vs-empty differences.

**2. (#781) `tinyint` signedness differs across engines.**
- ms `tinyint` (0–255) → my signed `tinyint`: 255 is clamped to 127. dmt fails the table, but clamped rows may remain (seen as an unvalidated mismatch in one run).
- ms → ch `Int8`: 255 wraps to −1 (caught).
- my signed `tinyint` → ms `tinyint`: −128 becomes 128 (caught).
- Fix: map by value range. ms `tinyint` → my `tinyint unsigned` / ch `UInt8`; my `tinyint` → ms `smallint`.

### P1: tables fail or types can't migrate

**3. (#782) Binary data cannot be loaded into MySQL.**
- `LOAD DATA` raises `Error 1300 Invalid utf8mb4 character string` for every binary type, in every direction into MySQL:
  - ms `binary`, `varbinary(max)`, `image`;
  - pg `bytea`;
  - my `varbinary`, `blob`, `bit(8)`, including my → my.
- 9 tables failed. This is the widest single gap.

**4. (#783) ClickHouse writer binds byte slices as Arrays.**
- Exact decimals from SQL Server fail with `Type mismatch ... Got: Array`: `decimal`, `numeric(38,*)`, `money`, `smallmoney` (5 failures).
- Binary types (`varbinary`, `image`, `bytea`, `blob`), PostgreSQL `json`/`jsonb` and MySQL `time` are stored as the text of a byte array, such as `[0,255,16]` (10 caught mismatches).
- `binary(4)` → `FixedString(4)` fails with "Too large string".
- dmt already converts these values for MySQL sources (`mysqlBytesAsString`, `dialect.go:386`). The same conversion is missing for SQL Server and PostgreSQL sources.

**5. (#784) SQL Server bulk copy rejects common Go value types.**
- `bulkcopy: invalid type for int column`:
  - ClickHouse `Int8`, `UInt8`, `Int16`, `UInt16`, `UInt32`;
  - `uint64` into `decimal(20,0)`: ch `UInt64` and my `bigint unsigned`.
- `invalid type for bit column: int64`: my `tinyint(1)`.
- `net.IP` into `nvarchar`: ch `IPv4`.
- 9 tables failed. Fix: normalize values to the types bulk copy accepts before `AddRow`.

**6. (#785) PostgreSQL `timetz` fails in every direction, including pg → pg.**
- pg → pg: `time out of range`.
- pg → ms: bulk copy can't parse `+05:30`.
- pg → my: the offset is truncated, with a `LOAD DATA` warning.
- Decide the cross-engine policy as #767–#769 did, for example converting to UTC or storing as text. At minimum, pg → pg must work.

**7. (#786) MySQL `TIME` values beyond the 24-hour range, and the raw-bytes reader.**
- my `time(6)` → ms and → pg fail: the reader passes `[]uint8` such as `-12:30:00.000000` and `838:59:59`, and the writers reject it.
- Policy: refuse before any change when values fall outside the target's range (profile them as #771 did), and parse in-range values to a time type.

**8. (#787) Declared precision above the target's maximum fails mid-transfer.**
- pg `numeric(50,10)` → ms `decimal(38,10)` and my `decimal(65,30)` → ms `decimal(38,30)` fail during bulk copy with "precision too large".
- Extend #771's profile-and-fit to declared precision: fit when the data allows, otherwise refuse before changing the target.

**9. (#788) ClickHouse dates and timestamps: range and fractions.**
- The writer drops all fractional seconds. Affected: ms `datetime2(7)`, `datetime`, `datetimeoffset`; pg `timestamp(6)`, `timestamptz`; my `datetime(6)`, `timestamp(6)`, all into `DateTime64(n)`.
- Dates pass through 32-bit `DateTime`:
  - ch → ch `Date` 2149-06-06 becomes 2106-02-07;
  - `Date32` 1900-01-01 becomes 1970-01-01.
- Mapping:
  - pg `timestamp(6)` → `DateTime64(3)` loses precision;
  - smalldatetime/datetime should map to `DateTime64` when the source range needs it;
  - values outside ClickHouse's range should be refused before any change.
- ms / my `time` → ClickHouse `String` holds `1970-01-01 00:00:00` instead of the clock value.
- About 14 caught mismatches.

**10. (#789) ClickHouse source types are refused by the SQL Server, MySQL and ClickHouse targets.**
- `Nullable(T)`, `Decimal`, `FixedString`, `LowCardinality`, `Enum8`, `DateTime64` and `Array` are refused with "unsupported source type".
- ch → ch refuses 10 of 27 types. ch → pg handles all of them, so the mappings exist for one target only.
- 28 refusals. Likely SMT normalization of ClickHouse wrapper and parameterised types, so it may need an SMT release.

**11. (#790) Common types refused even same-engine.**
- pg `interval`, enum types and `inet` are refused on every target, pg → pg included (12 refusals).
- my `year` is refused on every target, my → my included (4 refusals).
- my `bit(n)` → ch is refused.
- Same-engine refusal is the clearest gap: the target can always hold its own type. Likely needs SMT mapping entries.

**12. (#791) Values that read wrongly from ClickHouse.**
- `FixedString(4)` 'ab' carries NUL padding, which PostgreSQL rejects (`invalid byte sequence 0x00`).
- `IPv4` arrives as raw bytes or `net.IP` (pg: invalid UTF-8; ms: see issue 5).
- `DateTime64(6, 'UTC')` 2299-12-31 reads as 1715-06-13 in both dmt and the probe: an overflow in the ClickHouse driver past 2262. Check it upstream, and refuse or flag it until fixed.

**13. (#792) Smaller cross-engine value bugs.**
- pg `integer[]` → my `json`: the array literal `{1,2,3}` is written as-is and is invalid JSON (table fails).
- pg `integer[]` → ch is refused for a nullable Array.
- my `bit(8)` → pg `bit(8)`: "bit string length 1 does not match".
- pg unconstrained `numeric` → ch `Decimal(38,9)` loses scale; #771's profile-and-fit isn't applied to ClickHouse.
- pg `time` → my `time` rounds 23:59:59.999999 to 24:00:00: the MySQL `time` mapping loses the fractional-seconds precision.
- `real` → ch `Float32` 3.4e38 arrives one unit in the last place lower (pg, ms).
- ms `nchar(5)` → ch `FixedString(5)` overflows for multibyte text: FixedString counts bytes.

### P2/P3: validation

**14. (#793) CHAR padding differs between engines, and validation compares it strictly.**
- MySQL strips CHAR padding on read; SQL Server and PostgreSQL pad it.
- 6 caught mismatches: ms/pg char → my, my char → ms/pg.
- The stored data follows each engine's own CHAR rules. Proposed: compare CHAR values without trailing spaces in sample validation, and document the difference.

**15. (#794) Sample validation fails on correct data (23 false failures).**
- Empty string with MySQL on either side:
  - text types `varchar`, `nvarchar`, `text`, `longtext`, `set`, ch `String`;
  - the row digests of `''` differ; 13 results.
- JSON: pg `json` → pg `jsonb` and → my `json` compare text, not values.
- Exact numbers:
  - `uint64` → `numeric(20,0)`: my `bigint unsigned`, ch `UInt64`;
  - pg unconstrained `numeric` → my `decimal(65,30)`: trailing zeros.
- Booleans: ms `bit` → my `tinyint(1)`.
- Time: ms `time(0)` → my `time`.
- Arrays: ch `Array(Int32)` → pg `integer[]`. dmt's validation and the probe both report a mismatch; fix both canonical forms.
- Precision alignment for the accepted truncation (see "Accepted").

## Tracked separately

- #778: schema evolution adds or retypes unconstrained numeric without profiling.
- #759: Windows failure, waiting for details.

## Suggested order

1, 3, 2, 5, 4, 15, 6, 8, 7, 9, 11, 10, 12, 13, 14.

Silent loss comes first. Next come the two widest load failures (3 and 5) and the validation false failures, which teach users to ignore validation. The SMT-dependent refusals (10 and 11) come last, so they can share one SMT release.
