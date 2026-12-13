package validation

import (
	"bytes"
	"context"
	"database/sql"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/source"

	_ "modernc.org/sqlite"
)

// postgresSQLiteDecimalTable is a PostgreSQL NUMERIC column copied into
// SQLite, the shape #749 and #750 reproduce.
var postgresSQLiteDecimalTable = source.Table{
	Name:       "t",
	PrimaryKey: []string{"id"},
	PKColumns:  []source.Column{{Name: "id", DataType: "int"}},
	Columns:    []source.Column{{Name: "id", DataType: "int"}, {Name: "n", DataType: "numeric"}},
}

// sqliteDecimalDigestsMatch stores stored in a SQLite column declared as
// columnType, reads it back through the SQLite driver, and reports whether
// its sample digest matches the PostgreSQL source value pgText.
func sqliteDecimalDigestsMatch(t *testing.T, columnType string, stored any, pgText string) bool {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n " + columnType + ")"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (1, ?)", stored); err != nil {
		t.Fatal(err)
	}

	table := postgresSQLiteDecimalTable
	normalize := sampleValueNormalizer("postgres", "sqlite")
	cols := allColumnNames(table)
	tgtVals, found, err := fetchRowValues(context.Background(), Endpoint{DB: db, Driver: "sqlite"},
		table, cols, pkColumnNames(table), []any{int64(1)})
	if err != nil || !found {
		t.Fatalf("target fetch: found=%v err=%v", found, err)
	}

	// pgx scans NUMERIC as decimal text.
	srcVals := []any{int64(1), pgText}
	src, err := rowDigest(table, cols, srcVals, tgtVals, "postgres", normalize)
	if err != nil {
		t.Fatal(err)
	}
	tgt, err := rowDigest(table, cols, tgtVals, srcVals, "sqlite", normalize)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Equal(src, tgt)
}

// TestSQLiteRealIntegralSampling pins #749: SQLite stores both
// 9223372036854775808 and 9223372036854776000 as the REAL 2^63. Sampling
// must compare against the exact stored integer, not its shortest spelling.
func TestSQLiteRealIntegralSampling(t *testing.T) {
	for _, tc := range []struct {
		name, stored, source string
		match                bool
	}{
		{"exact 2^63", "9223372036854775808", "9223372036854775808", true},
		{"2^63 lost 192 units", "9223372036854776000", "9223372036854776000", false},
		{"beyond uint64", "36893488147419103232", "36893488147419103232", true},
		{"negative 2^63 lost units", "-9223372036854776000", "-9223372036854776000", false},
		{"small integral", "12", "12.0000", true},
		{"fraction", "12.34", "12.3400", true},
		{"changed fraction", "12.35", "12.3400", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sqliteDecimalDigestsMatch(t, "REAL", tc.stored, tc.source); got != tc.match {
				t.Fatalf("digests match = %v, want %v", got, tc.match)
			}
		})
	}
}

// TestSQLiteTextNumericSampling pins #750: an upsert can copy PostgreSQL
// NUMERIC(20,4) text into an existing SQLite TEXT column. Identical text must
// pass; a changed value or the rational spelling of the source must fail.
func TestSQLiteTextNumericSampling(t *testing.T) {
	for _, tc := range []struct {
		name, columnType, source string
		stored                   any
		match                    bool
	}{
		{"identical text", "TEXT", "12.3400", "12.3400", true},
		{"changed text", "TEXT", "12.3400", "12.3500", false},
		{"rational spelling", "TEXT", "12.3400", "617/50", false},
		{"different scale", "TEXT", "12.3400", "12.34", false},
		{"integer storage", "INTEGER", "12.0000", "12", true},
		{"changed integer storage", "INTEGER", "12.0000", "13", false},
		{"numeric storage", "NUMERIC", "12.3400", "12.3400", true},
		{"real storage", "REAL", "12.3400", "12.3400", true},
		{"blob storage", "BLOB", "12.3400", []byte("12.3400"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sqliteDecimalDigestsMatch(t, tc.columnType, tc.stored, tc.source); got != tc.match {
				t.Fatalf("digests match = %v, want %v", got, tc.match)
			}
		})
	}
}
