package generic

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/dbconfig"
	coredriver "github.com/johndauphine/dmt/v5/internal/driver"
)

// TestReaderProfileDecimalColumns pins the query composition and result
// mapping of #771's profiler: one scan, two catalog expressions per column,
// a column with no values reported as such, and names that need quoting. SQLite stands in for the
// engine; the PostgreSQL expressions themselves are verified live.
func TestReaderProfileDecimalColumns(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE "Order Details" (a INTEGER, "unit price" INTEGER, c INTEGER);
		INSERT INTO "Order Details" VALUES (3, 7, NULL), (5, 1, NULL);`); err != nil {
		t.Fatal(err)
	}
	cat, err := LoadCatalog("sqlite")
	if err != nil {
		t.Fatal(err)
	}
	cat.Queries.DecimalMaxScale = "MAX({column})"
	cat.Queries.DecimalMaxIntegerDigits = "MAX({column}) * 10"
	reader := &Reader{db: db, config: &dbconfig.SourceConfig{}, cat: cat, dialect: &Dialect{cat: cat}}
	profiles, err := reader.ProfileDecimalColumns(context.Background(), "", "Order Details", []string{"a", "unit price", "c"})
	if err != nil {
		t.Fatalf("ProfileDecimalColumns: %v", err)
	}
	want := map[string]coredriver.DecimalProfile{
		"a":          {MaxScale: 5, MaxIntegerDigits: 50, HasValues: true},
		"unit price": {MaxScale: 7, MaxIntegerDigits: 70, HasValues: true},
		"c":          {},
	}
	for name, w := range want {
		if profiles[name] != w {
			t.Fatalf("%s = %+v, want %+v", name, profiles[name], w)
		}
	}

	cat.Queries.DecimalMaxScale, cat.Queries.DecimalMaxIntegerDigits = "", ""
	if _, err := reader.ProfileDecimalColumns(context.Background(), "", "Order Details", []string{"a"}); !errors.Is(err, coredriver.ErrDecimalProfileUnsupported) {
		t.Fatalf("catalog without expressions: err = %v, want ErrDecimalProfileUnsupported", err)
	}
}
