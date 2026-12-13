package main

import (
	"strings"
	"testing"
)

func TestParseDMTOutput(t *testing.T) {
	out := strings.Join([]string{
		"2026-12-12 21:04:43 [INFO]   FAIL t_ndef                         sample_row   3 sampled rows; 0 missing, 3 value-mismatch",
		"OK   t_nempty                       sample_row   table is empty, nothing to sample",
		"OK   t_nint                         sample_row   3 sampled rows; all values match phase=validating run_id=a30bc44b",
		"Transferring t_timetz 0% | (0/3) [0s:0s]2026-12-12 21:30:14 [ERROR] Table t_timetz failed: writing chunk: bad time phase=transfer",
		"Error: deep validation (sample) failed",
	}, "\n")
	run := parseDMTOutput(out)
	if !run.validated || run.stopped {
		t.Fatalf("validated=%v stopped=%v", run.validated, run.stopped)
	}
	want := map[string]sampleVerdict{
		"t_ndef":   {"FAIL", "3 sampled rows; 0 missing, 3 value-mismatch"},
		"t_nempty": {"OK", "table is empty, nothing to sample"},
		"t_nint":   {"OK", "3 sampled rows; all values match"},
	}
	for table, w := range want {
		if run.samples[table] != w {
			t.Fatalf("%s = %+v, want %+v", table, run.samples[table], w)
		}
	}
	if run.tableErrors["t_timetz"] != "writing chunk: bad time" {
		t.Fatalf("table error = %q", run.tableErrors["t_timetz"])
	}
	if run.err != "deep validation (sample) failed" {
		t.Fatalf("err = %q", run.err)
	}

	stopped := parseDMTOutput("Error: drop_recreate stopped before changing the target: 1 of 1 table(s) cannot be created")
	if !stopped.stopped || stopped.validated {
		t.Fatalf("stopped=%v validated=%v", stopped.stopped, stopped.validated)
	}
}

func TestClassify(t *testing.T) {
	ok := dmtRun{samples: map[string]sampleVerdict{"t": {status: "OK"}}}
	fail := dmtRun{samples: map[string]sampleVerdict{"t": {status: "FAIL"}}}
	none := dmtRun{samples: map[string]sampleVerdict{}}
	changed := []cellDiff{{ID: 1, Source: "1", Target: "2"}}
	missing := []cellDiff{{ID: 1, Source: "1", Target: missingRow}}
	for _, tc := range []struct {
		name   string
		exists bool
		diffs  []cellDiff
		run    dmtRun
		want   outcome
	}{
		{"pass", true, nil, ok, outcomePass},
		{"silent loss", true, changed, ok, outcomeSilentLoss},
		{"caught", true, changed, fail, outcomeCaughtMismatch},
		{"false failure", true, nil, fail, outcomeFalseFailure},
		{"unvalidated match", true, nil, none, outcomeUnvalidated},
		{"unvalidated mismatch", true, changed, none, outcomeMismatchUnvalidated},
		{"missing rows", true, missing, none, outcomeTransferFailed},
		{"dmt failed the table, rows left behind", true, changed, dmtRun{tableErrors: map[string]string{"t": "LOAD DATA warning"}}, outcomeTransferFailed},
		{"refused", false, nil, dmtRun{stopped: true}, outcomeRefused},
		{"not created", false, nil, none, outcomeNotCreated},
	} {
		if got := classify(tc.exists, tc.diffs, tc.run, "t"); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestCompareValuesReportsMissingAndExtraRows(t *testing.T) {
	src := map[int64]any{1: int64(1), 2: int64(2)}
	tgt := map[int64]any{1: int64(1), 3: int64(3)}
	diffs := compareValues(src, tgt, kindInt, "postgres", "mysql")
	if len(diffs) != 2 || diffs[0] != (cellDiff{2, "2", missingRow}) || diffs[1] != (cellDiff{3, missingRow, "3"}) {
		t.Fatalf("diffs = %+v", diffs)
	}
}

func TestLoadCatalogsAreValid(t *testing.T) {
	for _, e := range allEngines {
		c, err := loadCatalog("catalogs", e)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Tables) == 0 {
			t.Fatalf("%s catalog is empty", e)
		}
	}
}

func TestCheckTableFilterRejectsUnknownNames(t *testing.T) {
	opts := options{sources: []string{"postgres"}, catalogDir: "catalogs", tables: map[string]bool{"t_uuid": true, "t_tim": true}}
	err := checkTableFilter(opts)
	if err == nil || !strings.Contains(err.Error(), "t_tim") || strings.Contains(err.Error(), "t_uuid") {
		t.Fatalf("err = %v, want it to name only t_tim", err)
	}
	opts.tables = map[string]bool{"t_uuid": true}
	if err := checkTableFilter(opts); err != nil {
		t.Fatal(err)
	}
}
