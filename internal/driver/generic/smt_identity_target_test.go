package generic

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/dbconfig"
	"github.com/johndauphine/dmt/v5/internal/driver"
)

// SQLite's describe reports a rowid-alias INTEGER PRIMARY KEY as nullable,
// but an AUTOINCREMENT column can never hold NULL. The reader must say so,
// or targets that refuse nullable keys (ClickHouse ORDER BY) reject it.
func TestSQLiteAutoincrementColumnIsNotNullable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "src.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT)`); err != nil {
		t.Fatal(err)
	}
	db.Close()

	cat, err := LoadCatalog("sqlite")
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(cat, &dbconfig.SourceConfig{Type: "sqlite", Database: path}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	tables, err := r.ExtractSchema(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || len(tables[0].Columns) != 2 {
		t.Fatalf("unexpected schema: %+v", tables)
	}
	id, note := tables[0].Columns[0], tables[0].Columns[1]
	if !id.IsIdentity || id.IsNullable {
		t.Fatalf("id: IsIdentity=%v IsNullable=%v, want identity and NOT NULL", id.IsIdentity, id.IsNullable)
	}
	if !note.IsNullable {
		t.Fatal("note became NOT NULL; only identity columns should change")
	}
}

// identitySourceTable is a sqlite table with an AUTOINCREMENT primary key,
// as the sqlite reader describes it (identity, NOT NULL).
func identitySourceTable() *driver.Table {
	return &driver.Table{
		Name: "orders",
		Columns: []driver.Column{
			{Name: "id", DataType: "integer", IsIdentity: true},
			{Name: "region", DataType: "varchar", MaxLength: 10},
		},
		PrimaryKey: []string{"id"},
	}
}

func identityTestWriter(t *testing.T, engine string) *Writer {
	t.Helper()
	cat, err := LoadCatalog(engine)
	if err != nil {
		t.Fatal(err)
	}
	return &Writer{
		cat:        cat,
		sourceType: "sqlite",
		ident:      identifierSanitizers[cat.Quoting.IdentifierSanitizer],
	}
}

// A target with no identity columns (ClickHouse) must still get a CREATE
// TABLE for a source identity column: the column becomes a plain column.
func TestCreateTableDropsIdentityForTargetWithoutIdentity(t *testing.T) {
	w := identityTestWriter(t, "clickhouse")
	src := identitySourceTable()

	// Guard: SMT itself still refuses identity for ClickHouse, so this test
	// proves the writer, not SMT, makes the table plannable.
	if _, err := driver.PlanCreateTable(driver.TableDDLRequest{
		SourceDBType: "sqlite", TargetDBType: "clickhouse", SourceTable: src,
	}); err == nil || !strings.Contains(err.Error(), "identity") {
		t.Fatalf("expected SMT to refuse ClickHouse identity, got err=%v", err)
	}

	ddlTable := w.tableForTargetDDL(src)
	ddl, err := driver.PlanCreateTable(driver.TableDDLRequest{
		SourceDBType: "sqlite", TargetDBType: "clickhouse", SourceTable: ddlTable,
	})
	if err != nil {
		t.Fatalf("PlanCreateTable after tableForTargetDDL: %v", err)
	}
	if !strings.Contains(ddl, "orders") || !strings.Contains(ddl, "id") {
		t.Fatalf("unexpected CREATE TABLE:\n%s", ddl)
	}

	// The caller's table is shared with later pipeline steps: unchanged.
	if !src.Columns[0].IsIdentity {
		t.Fatal("tableForTargetDDL modified the caller's table")
	}
	if ddlTable == src {
		t.Fatal("tableForTargetDDL returned the caller's table instead of a copy")
	}

	// Schema evolution renders the same relation, so it drops the flag too.
	req := w.smtEvolutionRequest(src, "")
	if req.Table.Columns[0].IsIdentity {
		t.Fatal("evolution request kept identity for a target without identity")
	}
}

// Targets that have identity columns keep the flag on both paths.
func TestCreateTableKeepsIdentityForTargetsWithIdentity(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "mssql", "sqlite"} {
		t.Run(engine, func(t *testing.T) {
			w := identityTestWriter(t, engine)
			src := identitySourceTable()
			if got := w.tableForTargetDDL(src); got != src {
				t.Fatal("tableForTargetDDL copied a table for a target that supports identity")
			}
			if req := w.smtEvolutionRequest(src, ""); !req.Table.Columns[0].IsIdentity {
				t.Fatal("evolution request dropped identity for a target that supports it")
			}
		})
	}
}
