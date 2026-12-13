package driver

import (
	"strings"
	"testing"
)

// TestPlanCreateTableUsesFittedDecimal pins #771: a fitted shape replaces the
// target's default for an unconstrained decimal, and without one the default
// stays.
func TestPlanCreateTableUsesFittedDecimal(t *testing.T) {
	for _, tc := range []struct {
		target string
		fit    *DecimalShape
		want   string
	}{
		{"mssql", &DecimalShape{Precision: 38, Scale: 20}, "DECIMAL(38,20)"},
		{"mssql", nil, "DECIMAL(38,18)"},
		{"mysql", &DecimalShape{Precision: 65, Scale: 15}, "DECIMAL(65,15)"},
	} {
		ddl, err := PlanCreateTable(TableDDLRequest{
			SourceDBType: "postgres",
			TargetDBType: tc.target,
			SourceTable: &Table{Name: "t", PrimaryKey: []string{"id"}, Columns: []Column{
				{Name: "id", DataType: "int4"},
				{Name: "v", DataType: "numeric", FullDataType: "numeric", IsNullable: true, FittedDecimal: tc.fit},
			}},
		})
		if err != nil {
			t.Fatalf("%s: PlanCreateTable: %v", tc.target, err)
		}
		if !strings.Contains(ddl, tc.want) {
			t.Fatalf("%s: DDL %q lacks %s", tc.target, ddl, tc.want)
		}
	}
}
