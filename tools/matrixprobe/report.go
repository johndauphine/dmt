package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// report is everything one probe run found.
type report struct {
	Generated  time.Time `json:"generated"`
	DMTVersion string    `json:"dmt_version"`
	Results    []result  `json:"results"`
}

// outcomeLabel is the short form used in the summary matrix.
var outcomeLabel = map[outcome]string{
	outcomeSilentLoss:          "silent loss",
	outcomeMismatchUnvalidated: "unvalidated mismatch",
	outcomeTransferFailed:      "transfer failed",
	outcomeNotCreated:          "not created",
	outcomeCaughtMismatch:      "caught mismatch",
	outcomeFalseFailure:        "false failure",
	outcomeUnvalidated:         "unvalidated",
	outcomeHarnessError:        "harness error",
	outcomeRefused:             "refused",
	outcomePass:                "pass",
}

// write saves matrix-report.json and matrix-report.md in dir.
func (r report) write(dir string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "matrix-report.json"), data, 0o644); err != nil {
		return err
	}
	md := filepath.Join(dir, "matrix-report.md")
	if err := os.WriteFile(md, []byte(r.markdown()), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "report: %s\n", md)
	return nil
}

func (r report) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Engine matrix probe\n\nGenerated %s with %s.\n\n", r.Generated.Format(time.RFC3339), r.DMTVersion)
	b.WriteString("Each cell counts source types that passed in that direction, then the rest by outcome. ")
	b.WriteString("\"Pass\" means every value matched under the probe's own comparison and dmt's sample validation agreed. ")
	b.WriteString("See docs/MATRIX_PROBE.md in the dmt repository for what each outcome means.\n\n")

	sources, targets := r.engines()
	b.WriteString("## Summary\n\n| source \\ target |")
	for _, t := range targets {
		fmt.Fprintf(&b, " %s |", t)
	}
	b.WriteString("\n| --- |" + strings.Repeat(" --- |", len(targets)) + "\n")
	for _, s := range sources {
		fmt.Fprintf(&b, "| **%s** |", s)
		for _, t := range targets {
			fmt.Fprintf(&b, " %s |", cellSummary(r.pair(s, t)))
		}
		b.WriteString("\n")
	}

	b.WriteString("\n## Findings by direction\n")
	for _, s := range sources {
		for _, t := range targets {
			var findings []result
			for _, res := range r.pair(s, t) {
				if res.Outcome != outcomePass {
					findings = append(findings, res)
				}
			}
			if len(findings) == 0 {
				continue
			}
			slices.SortStableFunc(findings, func(a, b result) int {
				return slices.Index(outcomeOrder, a.Outcome) - slices.Index(outcomeOrder, b.Outcome)
			})
			fmt.Fprintf(&b, "\n### %s → %s\n\n| type | target type | outcome | detail |\n| --- | --- | --- | --- |\n", s, t)
			for _, res := range findings {
				fmt.Fprintf(&b, "| `%s` | %s | %s | %s |\n", res.SourceType, code(res.TargetType), outcomeLabel[res.Outcome], cell(detail(res)))
			}
		}
	}

	b.WriteString("\n## Target types\n\nWhat each source type became on each target. Outcomes other than pass are in parentheses.\n")
	for _, s := range sources {
		fmt.Fprintf(&b, "\n### From %s\n\n| source type |", s)
		for _, t := range targets {
			fmt.Fprintf(&b, " %s |", t)
		}
		b.WriteString("\n| --- |" + strings.Repeat(" --- |", len(targets)) + "\n")
		for _, table := range r.sourceTables(s) {
			fmt.Fprintf(&b, "| `%s` |", table.SourceType)
			for _, t := range targets {
				res, ok := r.find(s, t, table.Table)
				switch {
				case !ok:
					b.WriteString(" |")
				case res.Outcome == outcomePass:
					fmt.Fprintf(&b, " %s |", code(res.TargetType))
				default:
					fmt.Fprintf(&b, " %s (%s) |", code(res.TargetType), outcomeLabel[res.Outcome])
				}
			}
			b.WriteString("\n")
		}
	}
	return b.String()
}

// engines returns the source and target engines in the report, in the
// standard engine order.
func (r report) engines() (sources, targets []string) {
	for _, e := range allEngines {
		for _, res := range r.Results {
			if res.Source == e && !slices.Contains(sources, e) {
				sources = append(sources, e)
			}
			if res.Target == e && !slices.Contains(targets, e) {
				targets = append(targets, e)
			}
		}
	}
	return sources, targets
}

func (r report) pair(source, target string) []result {
	var out []result
	for _, res := range r.Results {
		if res.Source == source && res.Target == target {
			out = append(out, res)
		}
	}
	return out
}

func (r report) find(source, target, table string) (result, bool) {
	for _, res := range r.Results {
		if res.Source == source && res.Target == target && res.Table == table {
			return res, true
		}
	}
	return result{}, false
}

// sourceTables lists a source engine's probe tables once each, in catalog order.
func (r report) sourceTables(source string) []result {
	var out []result
	seen := map[string]bool{}
	for _, res := range r.Results {
		if res.Source == source && !seen[res.Table] {
			seen[res.Table] = true
			out = append(out, res)
		}
	}
	return out
}

func cellSummary(results []result) string {
	if len(results) == 0 {
		return "—"
	}
	counts := map[outcome]int{}
	for _, res := range results {
		counts[res.Outcome]++
	}
	s := fmt.Sprintf("%d/%d", counts[outcomePass], len(results))
	if rest := summarizeNonPass(counts); rest != "" {
		s += "<br>" + rest
	}
	return s
}

// summarizeCounts spells every outcome count, most severe first.
func summarizeCounts(counts map[outcome]int) string {
	var parts []string
	for _, o := range outcomeOrder {
		if counts[o] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", counts[o], outcomeLabel[o]))
		}
	}
	return strings.Join(parts, ", ")
}

func summarizeNonPass(counts map[outcome]int) string {
	rest := map[outcome]int{}
	for o, n := range counts {
		if o != outcomePass {
			rest[o] = n
		}
	}
	return summarizeCounts(rest)
}

// detail explains a non-pass result in one line: the first differing value,
// or dmt's error.
func detail(res result) string {
	var parts []string
	if len(res.Diffs) > 0 {
		d := res.Diffs[0]
		s := fmt.Sprintf("id %d: %s → %s", d.ID, truncate(d.Source, 70), truncate(d.Target, 70))
		if len(res.Diffs) > 1 {
			s += fmt.Sprintf(" (%d of %d rows differ)", len(res.Diffs), res.Rows)
		}
		parts = append(parts, s)
	}
	if res.DMTSample != "" && res.Outcome != outcomeSilentLoss {
		parts = append(parts, "dmt "+res.DMTSample)
	}
	if res.DMTError != "" && (len(res.Diffs) == 0 || res.Outcome == outcomeTransferFailed) {
		parts = append(parts, truncate(errorReason(res.DMTError), 240))
	}
	return strings.Join(parts, "; ")
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + fmt.Sprintf("…(%d chars)", len(r))
}

func code(s string) string {
	if s == "" {
		return "—"
	}
	return "`" + s + "`"
}

// cell makes text safe inside a Markdown table cell.
func cell(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	return strings.Join(strings.Fields(s), " ")
}

// errorReason drops the wrapping dmt puts around a CREATE TABLE refusal and
// keeps SMT's reason, which names the type.
func errorReason(err string) string {
	const marker = "rendering CREATE TABLE with SMT: "
	if i := strings.LastIndex(err, marker); i >= 0 {
		return err[i+len(marker):]
	}
	return err
}
