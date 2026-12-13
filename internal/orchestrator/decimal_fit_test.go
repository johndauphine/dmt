package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/driver"
	"github.com/johndauphine/dmt/v5/internal/exitcodes"
	"github.com/johndauphine/dmt/v5/internal/source"
)

func TestFitDecimalShape(t *testing.T) {
	mssql := unconstrainedDecimalTargets["mssql"]
	mysql := unconstrainedDecimalTargets["mysql"]
	for _, tc := range []struct {
		name          string
		limits        decimalLimits
		scale, digits int
		want          int // scale; -1 = no fit
	}{
		{"fits the default", mssql, 2, 10, 18},
		{"default boundary", mssql, 18, 20, 18},
		{"more fraction", mssql, 20, 1, 20},
		{"tiny values", mssql, 38, 0, 38},
		{"more integer", mssql, 2, 25, 13},
		{"both widened to the limit", mssql, 19, 19, 19},
		{"too many digits", mssql, 20, 19, -1},
		{"integer part too long", mssql, 0, 39, -1},
		{"mysql default", mysql, 30, 35, 30},
		{"mysql more integer", mysql, 4, 50, 15},
		{"mysql scale over 30", mysql, 31, 1, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shape, ok := fitDecimalShape(driver.DecimalProfile{MaxScale: tc.scale, MaxIntegerDigits: tc.digits, HasValues: true}, tc.limits)
			if tc.want < 0 {
				if ok {
					t.Fatalf("fit = %+v, want no fit", shape)
				}
				return
			}
			if !ok || shape.Scale != tc.want || shape.Precision != tc.limits.maxPrecision {
				t.Fatalf("fit = %+v ok=%v, want DECIMAL(%d,%d)", shape, ok, tc.limits.maxPrecision, tc.want)
			}
			if shape.Precision-shape.Scale < tc.digits || shape.Scale < tc.scale {
				t.Fatalf("DECIMAL(%d,%d) cannot hold %d integer and %d fractional digits", shape.Precision, shape.Scale, tc.digits, tc.scale)
			}
		})
	}
}

// fakeDecimalProfiler is a source pool whose only working method is the
// profiler; the embedded nil Reader panics if anything else is called.
type fakeDecimalProfiler struct {
	driver.Reader
	profiles map[string]driver.DecimalProfile
	err      error
	asked    [][]string
}

func (f *fakeDecimalProfiler) ProfileDecimalColumns(_ context.Context, _, _ string, columns []string) (map[string]driver.DecimalProfile, error) {
	f.asked = append(f.asked, columns)
	return f.profiles, f.err
}

func decimalFitTable() []source.Table {
	return []source.Table{{Schema: "public", Name: "prices", Columns: []driver.Column{
		{Name: "id", DataType: "int4"},
		{Name: "bounded", DataType: "numeric", Precision: 10, Scale: 2},
		{Name: "tiny", DataType: "numeric"},
		{Name: "plain", DataType: "numeric"},
		{Name: "empty", DataType: "numeric"},
	}}}
}

func TestFitUnconstrainedDecimalsSizesFromData(t *testing.T) {
	src := &fakeDecimalProfiler{profiles: map[string]driver.DecimalProfile{
		"tiny":  {MaxScale: 20, MaxIntegerDigits: 1, HasValues: true},
		"plain": {MaxScale: 4, MaxIntegerDigits: 12, HasValues: true},
		"empty": {},
	}}
	tables := decimalFitTable()
	if err := fitUnconstrainedDecimals(context.Background(), src, "postgres", "sqlserver", tables); err != nil {
		t.Fatal(err)
	}
	if len(src.asked) != 1 || strings.Join(src.asked[0], ",") != "tiny,plain,empty" {
		t.Fatalf("profiled %v, want one scan of the unconstrained columns", src.asked)
	}
	cols := tables[0].Columns
	if fit := cols[2].FittedDecimal; fit == nil || *fit != (driver.DecimalShape{Precision: 38, Scale: 20}) {
		t.Fatalf("tiny = %+v, want DECIMAL(38,20)", fit)
	}
	for _, i := range []int{0, 1, 3, 4} {
		if cols[i].FittedDecimal != nil {
			t.Fatalf("%s fitted to %+v; columns that fit the default or are bounded must be left alone", cols[i].Name, *cols[i].FittedDecimal)
		}
	}
}

func TestFitUnconstrainedDecimalsStopsBeforeTargetChanges(t *testing.T) {
	src := &fakeDecimalProfiler{profiles: map[string]driver.DecimalProfile{
		"tiny":  {MaxScale: 30, MaxIntegerDigits: 10, HasValues: true},
		"plain": {MaxScale: 0, MaxIntegerDigits: 40, HasValues: true},
	}}
	err := fitUnconstrainedDecimals(context.Background(), src, "postgres", "mssql", decimalFitTable())
	if err == nil {
		t.Fatal("expected the run to stop")
	}
	for _, want := range []string{"before changing the target", "2 unconstrained decimal column(s)",
		"public.prices.tiny needs 10 integer and 30 fractional digits", "public.prices.plain needs 40 integer"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
	if code := exitcodes.FromError(err); code != exitcodes.TransferError {
		t.Fatalf("exit code = %d, want %d", code, exitcodes.TransferError)
	}
}

func TestFitUnconstrainedDecimalsDegrades(t *testing.T) {
	tables := decimalFitTable()
	unsupported := &fakeDecimalProfiler{err: driver.ErrDecimalProfileUnsupported}
	if err := fitUnconstrainedDecimals(context.Background(), unsupported, "postgres", "mssql", tables); err != nil {
		t.Fatalf("unsupported profiling must warn, not fail: %v", err)
	}
	failing := &fakeDecimalProfiler{err: errors.New("permission denied")}
	if err := fitUnconstrainedDecimals(context.Background(), failing, "postgres", "mssql", tables); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("a profiling failure must stop the run, got %v", err)
	}
	// Targets with an unconstrained decimal never scan the source.
	untouched := &fakeDecimalProfiler{}
	if err := fitUnconstrainedDecimals(context.Background(), untouched, "postgres", "postgres", tables); err != nil || len(untouched.asked) != 0 {
		t.Fatalf("postgres target scanned the source: err=%v asked=%v", err, untouched.asked)
	}
}
