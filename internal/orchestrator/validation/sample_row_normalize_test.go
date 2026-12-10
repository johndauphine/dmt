package validation

import (
	"context"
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
