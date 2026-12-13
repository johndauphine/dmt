package transfer

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/johndauphine/dmt/v5/internal/logging"
	"github.com/johndauphine/dmt/v5/internal/pool"
	"github.com/johndauphine/dmt/v5/internal/target"
	"math"
	"strconv"
	"strings"
)

// cleanupPartitionData removes any existing data for a partition's PK range (idempotent retry) - PostgreSQL version
func cleanupPartitionData(ctx context.Context, pgPool *pgxpool.Pool, schema string, job *Job) error {
	if job.Partition == nil || job.Partition.MinPK == nil {
		return nil
	}

	pkCol := target.SanitizePGIdentifier(job.Table.PrimaryKey[0])
	tableName := target.SanitizePGIdentifier(job.Table.Name)

	query := fmt.Sprintf(
		`DELETE FROM %s.%q WHERE %q >= $1 AND %q <= $2`,
		schema, tableName, pkCol, pkCol,
	)

	_, err := pgPool.Exec(ctx, query, job.Partition.MinPK, job.Partition.MaxPK)
	return err
}

// cleanupPartitionDataGeneric removes partition data using the appropriate pool interface
func cleanupPartitionDataGeneric(ctx context.Context, tgtPool pool.TargetPool, schema string, job *Job, mysqlBoolean bool) error {
	if job.Partition == nil || job.Partition.MinPK == nil {
		return nil
	}

	pkCol := job.Table.PrimaryKey[0]

	// Build query and args based on target type
	var query string
	var args []any

	switch tgtPool.DBType() {
	case "postgres":
		// PostgreSQL target - sanitize identifiers and use $N parameters
		sanitizedPK := postgresCleanupKey(pkCol, mysqlBoolean)
		sanitizedTable := target.SanitizePGIdentifier(job.Table.Name)
		query = fmt.Sprintf(
			`DELETE FROM %s.%q WHERE %s >= $1 AND %s <= $2`,
			schema, sanitizedTable, sanitizedPK, sanitizedPK,
		)
		args = []any{job.Partition.MinPK, job.Partition.MaxPK}
	case "mysql":
		// MySQL target - use backtick identifiers and ? positional parameters
		query = fmt.Sprintf(
			"DELETE FROM `%s`.`%s` WHERE `%s` >= ? AND `%s` <= ?",
			schema, job.Table.Name, pkCol, pkCol,
		)
		args = []any{job.Partition.MinPK, job.Partition.MaxPK}
	case "sqlite":
		// SQLite target - double-quoted identifiers, ? placeholders, no
		// schema qualification (SQLite has no schemas distinct from
		// attached databases).
		query = fmt.Sprintf(
			`DELETE FROM "%s" WHERE "%s" >= ? AND "%s" <= ?`,
			job.Table.Name, pkCol, pkCol,
		)
		args = []any{job.Partition.MinPK, job.Partition.MaxPK}
	case "mssql":
		// SQL Server target - use bracket identifiers and @p parameters
		query = fmt.Sprintf(
			`DELETE FROM [%s].[%s] WHERE [%s] >= @p1 AND [%s] <= @p2`,
			schema, job.Table.Name, pkCol, pkCol,
		)
		args = []any{sql.Named("p1", job.Partition.MinPK), sql.Named("p2", job.Partition.MaxPK)}
	default:
		return unsupportedKeysetCleanupError(tgtPool.DBType())
	}

	_, err := tgtPool.ExecRaw(ctx, query, args...)
	return err
}

// cleanupPartialData removes rows the reader will replay from the restored range.
func cleanupPartialData(ctx context.Context, tgtPool pool.TargetPool, schema, tableName, pkCol string, bounds resumeRange, mysqlBoolean bool) error {
	var deleteQuery string
	var args []any
	lowerOp := ">"
	if bounds.lastPKInclusive {
		lowerOp = ">="
	}

	switch tgtPool.DBType() {
	case "postgres":
		// PostgreSQL target - sanitize identifiers
		sanitizedPK := postgresCleanupKey(pkCol, mysqlBoolean)
		sanitizedTable := target.SanitizePGIdentifier(tableName)

		if bounds.maxPK != nil {
			deleteQuery = fmt.Sprintf(`DELETE FROM %s.%q WHERE %s %s $1 AND %s <= $2`,
				schema, sanitizedTable, sanitizedPK, lowerOp, sanitizedPK)
			args = []any{bounds.lastPK, bounds.maxPK}
		} else {
			deleteQuery = fmt.Sprintf(`DELETE FROM %s.%q WHERE %s %s $1`,
				schema, sanitizedTable, sanitizedPK, lowerOp)
			args = []any{bounds.lastPK}
		}
	case "mysql":
		// MySQL target - use backtick identifiers and ? positional parameters
		if bounds.maxPK != nil {
			deleteQuery = fmt.Sprintf("DELETE FROM `%s`.`%s` WHERE `%s` %s ? AND `%s` <= ?",
				schema, tableName, pkCol, lowerOp, pkCol)
			args = []any{bounds.lastPK, bounds.maxPK}
		} else {
			deleteQuery = fmt.Sprintf("DELETE FROM `%s`.`%s` WHERE `%s` %s ?",
				schema, tableName, pkCol, lowerOp)
			args = []any{bounds.lastPK}
		}
	case "sqlite":
		// SQLite target - double-quoted identifiers, ? placeholders, no
		// schema qualification.
		if bounds.maxPK != nil {
			deleteQuery = fmt.Sprintf(`DELETE FROM "%s" WHERE "%s" %s ? AND "%s" <= ?`,
				tableName, pkCol, lowerOp, pkCol)
			args = []any{bounds.lastPK, bounds.maxPK}
		} else {
			deleteQuery = fmt.Sprintf(`DELETE FROM "%s" WHERE "%s" %s ?`,
				tableName, pkCol, lowerOp)
			args = []any{bounds.lastPK}
		}
	case "mssql":
		// SQL Server target
		if bounds.maxPK != nil {
			deleteQuery = fmt.Sprintf(`DELETE FROM [%s].[%s] WHERE [%s] %s @p1 AND [%s] <= @p2`,
				schema, tableName, pkCol, lowerOp, pkCol)
			args = []any{sql.Named("p1", bounds.lastPK), sql.Named("p2", bounds.maxPK)}
		} else {
			deleteQuery = fmt.Sprintf(`DELETE FROM [%s].[%s] WHERE [%s] %s @p1`,
				schema, tableName, pkCol, lowerOp)
			args = []any{sql.Named("p1", bounds.lastPK)}
		}
	default:
		return unsupportedKeysetCleanupError(tgtPool.DBType())
	}

	rowsAffected, err := tgtPool.ExecRaw(ctx, deleteQuery, args...)
	if err != nil {
		return err
	}
	if rowsAffected > 0 {
		logging.Debug("Removed %d stale rows from %s beyond pk=%v", rowsAffected, tableName, bounds.lastPK)
	}
	return nil
}

func unsupportedKeysetCleanupError(dbType string) error {
	return fmt.Errorf("target %q does not support synchronous keyset cleanup; start a fresh run after truncating or recreating the target table", dbType)
}

func parseResumeRowNum(lastPK any) (int64, bool) {
	if lastPK == nil {
		return 0, false
	}
	switch v := lastPK.(type) {
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		return int64(v), true
	case string:
		parsed, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			return parsed, true
		}
	}
	return 0, false
}

func parseNumericPK(value any) (int64, bool) {
	if value == nil {
		return 0, false
	}
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		// A range boundary is only valid when it represents an int64 exactly.
		// Truncating a fractional value could make #667 skip or duplicate rows.
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v || v < -math.Exp2(63) || v >= math.Exp2(63) {
			return 0, false
		}
		return int64(v), true
	case string:
		parsed, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			return parsed, true
		}
	case []byte:
		// go-sql-driver/mysql can scan aggregate numeric expressions as bytes.
		// Parse their textual form under the same int64 rule as legacy strings.
		parsed, err := strconv.ParseInt(string(v), 10, 64)
		if err == nil {
			return parsed, true
		}
	}
	return 0, false
}

// isTableNotFoundError reports whether err is a "table/relation does not
// exist" error from any supported engine. The pre-transfer truncate
// (transfer.go) treats this as benign — on a fresh drop_recreate run the
// table is created before transfer, but a defensive not-found must not be
// confused with a real failure (permission denied, lock timeout), which
// would otherwise be silently swallowed and resurface later as a confusing
// duplicate-key error against un-truncated stale rows (#619).
func isTableNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	// Guard the ambiguous case first (codex review on #619): SQL Server
	// reports a permission-denied TRUNCATE as `Cannot find the object "x"
	// because it does not exist or you do not have permissions` — the same
	// wording it uses for a truly-absent table. Anything mentioning a
	// permission problem is NOT benign; surface it. Over-warning on a
	// genuinely-absent table with this exact wording is a harmless cosmetic
	// cost; swallowing a permission failure is the bug we're fixing.
	if strings.Contains(s, "permission") || strings.Contains(s, "denied") {
		return false
	}
	// postgres: relation "x" does not exist; mysql: table 'x' doesn't exist;
	// sqlite: no such table: x; mssql: invalid object name 'x'.
	switch {
	case strings.Contains(s, "does not exist"),
		strings.Contains(s, "doesn't exist"),
		strings.Contains(s, "no such table"),
		strings.Contains(s, "invalid object name"),
		strings.Contains(s, "cannot find the object"),
		strings.Contains(s, "unknown table"):
		return true
	}
	return false
}

// Interpret old checkpoints written after the MySQL boolean converter.
func mysqlBooleanCursor(value any) any {
	if flag, ok := value.(bool); ok {
		if flag {
			return int64(1)
		}
		return int64(0)
	}
	if n, ok := parseNumericPK(value); ok {
		return n
	}
	return value
}

func postgresCleanupKey(column string, mysqlBoolean bool) string {
	q := fmt.Sprintf("%q", target.SanitizePGIdentifier(column))
	if !mysqlBoolean {
		return q
	}
	// Generated BOOLEAN and existing integer targets both compare in the
	// original MySQL key space. Restrict this to TINYINT(1) keys.
	return fmt.Sprintf("CASE %[1]s::text WHEN 'true' THEN 1 WHEN 'false' THEN 0 ELSE %[1]s::text::bigint END", q)
}
