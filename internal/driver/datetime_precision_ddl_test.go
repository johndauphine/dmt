package driver

import (
	"strings"
	"testing"
)

// TestPlanCreateTableKeepsSQLServerDatetimePrecision pins #768: the source's
// fractional-seconds precision reaches SMT, so targets keep it (clamping to
// their maximum, which SMT reports as a warning) instead of using defaults.
func TestPlanCreateTableKeepsSQLServerDatetimePrecision(t *testing.T) {
	fsp := func(n int) *int { return &n }
	for _, tc := range []struct {
		target, typ string
		precision   *int
		want        string
	}{
		{"postgres", "datetime2", fsp(7), "timestamp(6) without time zone"},
		{"postgres", "datetime2", fsp(3), "timestamp(3) without time zone"},
		{"postgres", "datetimeoffset", fsp(7), "timestamp(6) with time zone"},
		{"postgres", "time", fsp(7), "time(6)"},
		{"postgres", "datetime", fsp(3), "timestamp(3) without time zone"},
		{"postgres", "datetime2", nil, "timestamp without time zone"},
		{"mssql", "datetime2", fsp(7), "DATETIME2(7)"},
		{"mssql", "time", fsp(0), "TIME(0)"},
		// MySQL TIME without a precision keeps no fractional seconds at all.
		{"mysql", "time", fsp(7), "TIME(6)"},
	} {
		t.Run(tc.target+"/"+tc.typ, func(t *testing.T) {
			ddl, err := PlanCreateTable(TableDDLRequest{
				SourceDBType: "mssql",
				TargetDBType: tc.target,
				SourceTable: &Table{Name: "t", PrimaryKey: []string{"id"}, Columns: []Column{
					{Name: "id", DataType: "int"},
					{Name: "v", DataType: tc.typ, FullDataType: tc.typ, IsNullable: true, DatetimePrecision: tc.precision},
				}},
			})
			if err != nil {
				t.Fatalf("PlanCreateTable: %v", err)
			}
			if !strings.Contains(ddl, tc.want) {
				t.Fatalf("DDL %q does not contain %q", ddl, tc.want)
			}
		})
	}
}
