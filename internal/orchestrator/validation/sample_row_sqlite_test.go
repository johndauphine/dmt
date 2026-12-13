package validation

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	tgt, found, err := fetchRowDigest(context.Background(), Endpoint{DB: db, Driver: "sqlite"},
		table, allColumnNames(table), pkColumnNames(table), []any{int64(1)}, normalize)
	if err != nil || !found {
		t.Fatalf("target fetch: found=%v err=%v", found, err)
	}

	// pgx scans NUMERIC as decimal text; hash the source row the same way.
	h := sha256.New()
	for i, value := range []any{int64(1), pgText} {
		if err := (CanonicalEncoder{}).WriteValue(h, normalize(table.Columns[i], value, "postgres")); err != nil {
			t.Fatal(err)
		}
	}
	return bytes.Equal(h.Sum(nil), tgt)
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
