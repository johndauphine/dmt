package generic

import (
	"context"
	"database/sql"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/dbconfig"
	coredriver "github.com/johndauphine/dmt/v5/internal/driver"
)

// TestReaderLoadColumnsReadsDatetimePrecision pins #768: with
// datetime_precision_in_describe, the trailing describe column becomes
// Column.DatetimePrecision, and NULL (non-temporal types) stays nil.
func TestReaderLoadColumnsReadsDatetimePrecision(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()

	// (ordinal, name, type, max_length, precision, scale, nullable,
	// default, pk_ordinal, is_identity, datetime_precision)
	describeTable := `
SELECT 1, 'id', 'int', 0, 10, 0, 0, NULL, 1, 1, NULL WHERE ? = 'dbo' AND ? = 't'
UNION ALL SELECT 2, 'created', 'datetime2', 0, 0, 0, 1, NULL, 0, 0, 7
UNION ALL SELECT 3, 'opened', 'time', 0, 0, 0, 1, NULL, 0, 0, 0
`
	reader := &Reader{
		db:     db,
		config: &dbconfig.SourceConfig{},
		cat: &Catalog{Introspection: IntrospectionSpec{
			UsesSchema:                  true,
			DescribeTable:               describeTable,
			IdentityInDescribe:          true,
			DatetimePrecisionInDescribe: true,
		}},
	}
	table := &coredriver.Table{Name: "t", Schema: "dbo"}
	if err := reader.loadColumns(context.Background(), table); err != nil {
		t.Fatalf("loadColumns: %v", err)
	}
	if len(table.Columns) != 3 {
		t.Fatalf("columns = %d, want 3", len(table.Columns))
	}
	if p := table.Columns[0].DatetimePrecision; p != nil {
		t.Fatalf("int column DatetimePrecision = %d, want nil", *p)
	}
	for i, want := range map[int]int{1: 7, 2: 0} {
		if p := table.Columns[i].DatetimePrecision; p == nil || *p != want {
			t.Fatalf("column %s DatetimePrecision = %v, want %d", table.Columns[i].Name, p, want)
		}
	}
	if !table.Columns[0].IsIdentity {
		t.Fatal("identity column lost when the precision column follows it")
	}
}
