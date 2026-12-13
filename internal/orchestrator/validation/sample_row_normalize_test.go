package validation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/driver"
	"github.com/johndauphine/dmt/v5/internal/source"

	_ "modernc.org/sqlite"
)

// TestSampleRowAppliesTransferValueConverters pins the PR #745 review fix:
// a SQL Server uniqueidentifier is read as 16 mixed-endian bytes but the
// transfer writes it as UUID text, so sampling must normalize source values
// with the transfer's converters before comparing digests.
func TestSampleRowAppliesTransferValueConverters(t *testing.T) {
	open := func(ddl string, guid any) *sql.DB {
		t.Helper()
		db, err := sql.Open("sqlite", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { db.Close() })
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("INSERT INTO items VALUES (1, ?)", guid); err != nil {
			t.Fatal(err)
		}
		return db
	}
	// Mixed-endian SQL Server GUID bytes and the UUID text the transfer writes.
	src := open("CREATE TABLE items (id INTEGER PRIMARY KEY, guid BLOB)",
		[]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
	tgt := open("CREATE TABLE items (id INTEGER PRIMARY KEY, guid TEXT)",
		"03020100-0504-0706-0809-0a0b0c0d0e0f")

	table := source.Table{
		Name:       "items",
		PrimaryKey: []string{"id"},
		PKColumns:  []source.Column{{Name: "id", DataType: "int"}},
		Columns:    []source.Column{{Name: "id", DataType: "int"}, {Name: "guid", DataType: "uniqueidentifier"}},
	}
	converters := func(tbl source.Table, cols []string) []func(any) any {
		typeOf := map[string]string{}
		for _, c := range tbl.Columns {
			typeOf[c.Name] = c.DataType
		}
		types := make([]string, len(cols))
		for i, c := range cols {
			types[i] = typeOf[c]
		}
		return driver.DefaultValueConverters(types)
	}

	pass := SampleRow{N: 10}
	ctx := context.Background()
	tgtEP := Endpoint{DB: tgt, Driver: "sqlite"}
	if raw := pass.Run(ctx, Endpoint{DB: src, Driver: "sqlite"}, tgtEP, table); raw.Status != "fail" {
		t.Fatalf("without converters the raw GUID bytes should not match UUID text; got %+v", raw)
	}
	got := pass.Run(ctx, Endpoint{DB: src, Driver: "sqlite", ValueConverters: converters}, tgtEP, table)
	if got.Status != "ok" {
		t.Fatalf("normalized GUID should match the transferred UUID text; got %+v", got)
	}
}

func TestNormalizePostgresSQLiteValue(t *testing.T) {
	for _, tc := range []struct {
		name, dataType string
		source, target any
		match          bool
	}{
		{"true", "bool", true, int64(1), true},
		{"false", "boolean", false, int64(0), true},
		{"changed flag", "boolean", true, int64(0), false},
		{"invalid flag", "boolean", true, int64(2), false},
		{"decimal real", "numeric", "12.34", float64(12.34), true},
		{"decimal integer", "decimal", []byte("12.00"), int64(12), true},
		{"changed decimal", "numeric", "12.34", float64(12.35), false},
		{"lost precision", "numeric", "12.3400000000000001", float64(12.34), false},
		{"large integer", "numeric", "9007199254740993", int64(9007199254740993), true},
		{"text that looks like the expected rational", "numeric", "12.34", "617/50", false},
		{"rounded integer", "numeric", "9007199254740993", float64(9007199254740992), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := normalizePostgresSQLiteValue(tc.dataType, tc.source, false, tc.target)
			tgt := normalizePostgresSQLiteValue(tc.dataType, tc.target, true, tc.source)
			if (src == tgt) != tc.match {
				t.Fatalf("normalized %v and %v, want match=%v", src, tgt, tc.match)
			}
		})
	}
}

type testExactDecimal string

func (d testExactDecimal) String() string { return string(d) }

func TestCrossEngineSampleDigests(t *testing.T) {
	for _, tc := range []struct {
		name, src, tgt, typ string
		from, to            any
		match               bool
	}{
		{"boolean", "postgres", "mysql", "boolean", true, int64(1), true},
		{"changed boolean", "postgres", "mysql", "boolean", true, int64(0), false},
		{"non-boolean integer", "postgres", "mysql", "boolean", true, int64(2), false},
		{"decimal", "postgres", "clickhouse", "numeric", "9007199254740993.1250", testExactDecimal("9007199254740993.125"), true},
		{"changed decimal", "postgres", "clickhouse", "numeric", "9007199254740993.1250", testExactDecimal("9007199254740993.1251"), false},
		{"reverse decimal", "clickhouse", "postgres", "Decimal(20,4)", testExactDecimal("12.34"), "12.3400", true},
		{"MySQL decimal", "mysql", "clickhouse", "decimal", []byte("12.3400"), testExactDecimal("12.34"), true},
		{"reverse MySQL decimal", "clickhouse", "mysql", "Decimal(20,4)", testExactDecimal("12.34"), []byte("12.3400"), true},
		{"empty binary versus NULL", "mysql", "postgres", "varbinary", []byte{}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			normalize := sampleValueNormalizer(tc.src, tc.tgt)
			digest := func(value any, endpoint string, peer any) []byte {
				if normalize != nil {
					value = normalize(source.Column{DataType: tc.typ}, value, endpoint, peer)
				}
				h := sha256.New()
				if err := (CanonicalEncoder{}).WriteValue(h, value); err != nil {
					t.Fatal(err)
				}
				return h.Sum(nil)
			}
			if got := bytes.Equal(digest(tc.from, tc.src, tc.to), digest(tc.to, tc.tgt, tc.from)); got != tc.match {
				t.Fatalf("digests match = %v, want %v", got, tc.match)
			}
		})
	}
}

func TestSampleTargetKeyValuesForMixedPostgresKey(t *testing.T) {
	keys := []any{true, int64(42), false, int64(2)}
	got := sampleTargetKeyValues(keys, []int{0, 3})
	if got[0] != int64(1) || got[1] != int64(42) || got[2] != false || got[3] != int64(2) || keys[0] != true {
		t.Fatalf("unexpected adapted keys %v, input %v", got, keys)
	}
}

// TestSQLServerGUIDSampleText pins #767: a SQL Server target scans a
// uniqueidentifier as 16 mixed-endian bytes, which must compare equal to the
// UUID text read from a PostgreSQL uuid (or converted SQL Server) source.
func TestSQLServerGUIDSampleText(t *testing.T) {
	wire := []byte{0xFF, 0x19, 0x96, 0x6F, 0x86, 0x8B, 0x11, 0xD0,
		0xB4, 0x2D, 0x00, 0xC0, 0x4F, 0xC9, 0x64, 0xFF}
	changed := bytes.Clone(wire)
	changed[15] = 0x00
	digest := func(normalize sampleNormalizer, typ string, value any, endpoint string) []byte {
		if normalize != nil {
			value = normalize(source.Column{DataType: typ}, value, endpoint, nil)
		}
		h := sha256.New()
		if err := (CanonicalEncoder{}).WriteValue(h, value); err != nil {
			t.Fatal(err)
		}
		return h.Sum(nil)
	}
	const text = "6f9619ff-8b86-d011-b42d-00c04fc964ff"
	for _, tc := range []struct {
		name, src, typ string
		target         any
		match          bool
	}{
		{"postgres uuid", "postgres", "uuid", wire, true},
		{"sql server guid", "mssql", "uniqueidentifier", wire, true},
		{"changed guid", "postgres", "uuid", changed, false},
		{"binary column untouched", "postgres", "bytea", wire, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			normalize := withSQLServerGUIDText("mssql", sampleValueNormalizer(tc.src, "mssql"))
			got := bytes.Equal(digest(normalize, tc.typ, text, tc.src), digest(normalize, tc.typ, tc.target, "mssql"))
			if got != tc.match {
				t.Fatalf("digests match = %v, want %v", got, tc.match)
			}
		})
	}
	if withSQLServerGUIDText("postgres", nil) != nil {
		t.Fatal("non-SQL Server targets should keep their normalizer unchanged")
	}
}
