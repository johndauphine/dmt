package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// dmtRun is the result of one `dmt run`.
type dmtRun struct {
	exitCode int
	// samples maps a table to dmt's own sample verdict (OK, FAIL or WARN)
	// and its detail. A table dmt never sampled is absent.
	samples map[string]sampleVerdict
	// validated reports that dmt reached sample validation, so every
	// selected table was transferred.
	validated bool
	err       string // dmt's final error line, when it failed
	// tableErrors maps a table to the cause dmt logged when it failed.
	tableErrors map[string]string
	stopped     bool   // dmt stopped before changing the target
	log         string // full combined output
}

type sampleVerdict struct {
	status string
	detail string
}

// sampleLine matches dmt's sample validation rows, with or without the log
// prefix, for example "  OK   t_int   sample_row   4 sampled rows; all values match".
var sampleLine = regexp.MustCompile(`(?:^|\s)(OK|FAIL|WARN)\s+(t_[a-z0-9_]+)\s+sample_row\s+(.*)$`)

// tableErrorLine matches dmt's per-table failure, which can follow a progress
// bar on the same line: "[ERROR] Table t_timetz failed: writing chunk: ...".
var tableErrorLine = regexp.MustCompile(`\[ERROR\] Table (t_[a-z0-9_]+) failed: (.*)$`)

// runDMT migrates the given tables from source to target with drop_recreate
// and sample validation, and parses the outcome.
func runDMT(ctx context.Context, opts options, workDir string, src, tgt engine, srcDB, tgtDB string, tables []string, label string) (dmtRun, error) {
	stateDir := filepath.Join(workDir, "state-"+label)
	config := fmt.Sprintf(`source: %s
target: %s
migration:
  data_dir: %q
  runtime_tuning: false
  sample_validation: true
  target_mode: drop_recreate
  include_tables: [%s]
`, src.endpoint(srcDB), tgt.endpoint(tgtDB), stateDir, strings.Join(tables, ", "))
	configPath := filepath.Join(workDir, label+".yaml")
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		return dmtRun{}, err
	}

	runCtx, cancel := context.WithTimeout(ctx, opts.runTimeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, opts.dmtPath, "--config", configPath, "run", "--confirm-backup")
	cmd.Env = append(os.Environ(),
		"DMT_SECRETS_FILE="+filepath.Join(workDir, "no-secrets.yaml"),
		src.passwordEnv()+"="+src.password,
		tgt.passwordEnv()+"="+tgt.password,
	)
	out, err := cmd.CombinedOutput()
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return dmtRun{}, fmt.Errorf("dmt run %s timed out after %s", label, opts.runTimeout)
	}
	run := parseDMTOutput(string(out))
	var exitErr *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &exitErr):
		run.exitCode = exitErr.ExitCode()
	default:
		return dmtRun{}, fmt.Errorf("starting dmt: %w", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, label+".log"), out, 0o600); err != nil {
		return dmtRun{}, err
	}
	return run, nil
}

// parseDMTOutput reads dmt's sample verdicts and final error from its output.
func parseDMTOutput(out string) dmtRun {
	run := dmtRun{samples: map[string]sampleVerdict{}, tableErrors: map[string]string{}, log: out}
	scanner := bufio.NewScanner(strings.NewReader(out))
	scanner.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if m := sampleLine.FindStringSubmatch(line); m != nil {
			detail := m[3]
			if i := strings.Index(detail, " phase="); i >= 0 {
				detail = detail[:i]
			}
			run.samples[m[2]] = sampleVerdict{status: m[1], detail: strings.TrimSpace(detail)}
			run.validated = true
		}
		if m := tableErrorLine.FindStringSubmatch(line); m != nil {
			cause := m[2]
			if i := strings.Index(cause, " phase="); i >= 0 {
				cause = cause[:i]
			}
			run.tableErrors[m[1]] = strings.TrimSpace(cause)
		}
		if strings.Contains(line, "Deep Validation (sample)") {
			run.validated = true
		}
		if rest, ok := strings.CutPrefix(line, "Error: "); ok {
			run.err = strings.TrimSpace(rest)
		}
		if strings.Contains(line, "stopped before changing the target") {
			run.stopped = true
		}
	}
	return run
}

// dmtVersion returns the first line of `dmt --version`.
func dmtVersion(ctx context.Context, path string) string {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, path, "--version").CombinedOutput()
	if err != nil {
		return "unknown"
	}
	line, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
	return line
}
