package orchestrator

import (
	"testing"

	"github.com/johndauphine/dmt/v5/internal/source"
)

// TestTransferValueConvertersMatchTransferNormalization pins the PR #745
// review fix: deep validation resolves the source dialect's converters from
// the lowercased source DataType, the same way the transfer does, so a SQL
// Server uniqueidentifier is compared as the UUID text PostgreSQL stores.
func TestTransferValueConvertersMatchTransferNormalization(t *testing.T) {
	convs := transferValueConverters("mssql", "postgres")
	if convs == nil {
		t.Fatal("mssql source must resolve value converters")
	}
	table := source.Table{Columns: []source.Column{
		{Name: "id", DataType: "int"},
		{Name: "RowGuid", DataType: "UNIQUEIDENTIFIER"},
	}}
	got := convs(table, []string{"RowGuid", "id"})
	if len(got) != 2 || got[0] == nil || got[1] != nil {
		t.Fatalf("expected a converter for the GUID column only, got %d entries", len(got))
	}
	raw := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	if v := got[0](raw); v != "03020100-0504-0706-0809-0a0b0c0d0e0f" {
		t.Fatalf("GUID normalized to %v", v)
	}
	if transferValueConverters("no-such-engine", "postgres") != nil {
		t.Fatal("an unknown source engine must disable normalization")
	}
}
