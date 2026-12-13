package main

import (
	"sort"
)

// outcome is what happened to one source type in one direction, ordered
// below from most to least severe.
type outcome string

const (
	// silentLoss: the target holds different values and dmt's own sample
	// validation reported success.
	outcomeSilentLoss outcome = "silent_loss"
	// mismatchUnvalidated: the target holds different values and dmt did
	// not sample the table.
	outcomeMismatchUnvalidated outcome = "mismatch_unvalidated"
	// transferFailed: dmt reported the table failed during transfer, or rows
	// are missing. Rows dmt loaded before failing may remain, and whether
	// they do can vary between runs, so the diffs are kept for detail only.
	outcomeTransferFailed outcome = "transfer_failed"
	// notCreated: dmt failed without creating the table and did not say it
	// stopped before changing the target.
	outcomeNotCreated outcome = "not_created"
	// caughtMismatch: the target holds different values and dmt's sample
	// validation reported it.
	outcomeCaughtMismatch outcome = "caught_mismatch"
	// falseFailure: the target holds the source's values but dmt's sample
	// validation reported a mismatch.
	outcomeFalseFailure outcome = "false_failure"
	// unvalidated: values match but dmt reported no sample verdict.
	outcomeUnvalidated outcome = "unvalidated"
	// refused: dmt stopped before changing the target, as designed for a
	// type the target cannot hold.
	outcomeRefused outcome = "refused"
	outcomePass    outcome = "pass"
	// harnessError: the probe itself could not read a side.
	outcomeHarnessError outcome = "harness_error"
)

// outcomeOrder lists outcomes from most to least severe for reports.
var outcomeOrder = []outcome{
	outcomeSilentLoss, outcomeMismatchUnvalidated, outcomeTransferFailed, outcomeNotCreated,
	outcomeCaughtMismatch, outcomeFalseFailure, outcomeUnvalidated, outcomeHarnessError,
	outcomeRefused, outcomePass,
}

// result is one source type migrated in one direction.
type result struct {
	Source     string     `json:"source"`
	Target     string     `json:"target"`
	Table      string     `json:"table"`
	SourceType string     `json:"source_type"`
	Kind       kind       `json:"kind"`
	TargetType string     `json:"target_type,omitempty"`
	Outcome    outcome    `json:"outcome"`
	DMTSample  string     `json:"dmt_sample,omitempty"`
	DMTError   string     `json:"dmt_error,omitempty"`
	Diffs      []cellDiff `json:"diffs,omitempty"`
	Rows       int        `json:"rows"`
}

// cellDiff is one row whose canonical value differs between the sides.
type cellDiff struct {
	ID     int64  `json:"id"`
	Source string `json:"source"`
	Target string `json:"target"`
}

const missingRow = "<missing row>"

// compareValues returns the rows whose canonical values differ, in id order.
func compareValues(src, tgt map[int64]any, k kind, srcEngine, tgtEngine string) []cellDiff {
	ids := make(map[int64]bool, len(src)+len(tgt))
	for id := range src {
		ids[id] = true
	}
	for id := range tgt {
		ids[id] = true
	}
	ordered := make([]int64, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })

	var diffs []cellDiff
	for _, id := range ordered {
		s, t := missingRow, missingRow
		if v, ok := src[id]; ok {
			s = canonical(v, k, srcEngine)
		}
		if v, ok := tgt[id]; ok {
			t = canonical(v, k, tgtEngine)
		}
		if s != t {
			diffs = append(diffs, cellDiff{ID: id, Source: s, Target: t})
		}
	}
	return diffs
}

// classify decides a table's outcome from what the probe found on the target
// and what dmt reported.
func classify(tableExists bool, diffs []cellDiff, run dmtRun, table string) outcome {
	if !tableExists {
		if run.stopped {
			return outcomeRefused
		}
		return outcomeNotCreated
	}
	if _, failed := run.tableErrors[table]; failed {
		return outcomeTransferFailed
	}
	verdict, sampled := run.samples[table]
	if len(diffs) == 0 {
		switch {
		case !sampled:
			return outcomeUnvalidated
		case verdict.status == "FAIL":
			return outcomeFalseFailure
		}
		return outcomePass
	}
	for _, d := range diffs {
		if d.Target == missingRow {
			return outcomeTransferFailed
		}
	}
	switch {
	case !sampled:
		return outcomeMismatchUnvalidated
	case verdict.status == "FAIL":
		return outcomeCaughtMismatch
	}
	return outcomeSilentLoss
}
