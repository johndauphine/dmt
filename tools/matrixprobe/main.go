// Command matrixprobe migrates one table per source type between every pair
// of database engines with dmt, then checks every value on both sides with
// its own comparison, independent of dmt's sample validation. It writes a
// report of what each type became on each target and how it fared.
//
// Start the disposable servers, build dmt, and run it from the repository
// root:
//
//	make matrix-probe-up
//	make build
//	go run ./tools/matrixprobe
//
// See docs/MATRIX_PROBE.md for flags, outcomes and how to add types.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type options struct {
	sources, targets []string
	tables           map[string]bool
	dmtPath          string
	catalogDir       string
	outDir           string
	keep             bool
	sameEngine       bool
	runTimeout       time.Duration
	waitTimeout      time.Duration
}

var allEngines = []string{"mssql", "postgres", "mysql", "clickhouse"}

func main() {
	// Read every timestamp the drivers return in UTC, whatever the host's
	// zone, so wall clocks compare the same on every machine.
	time.Local = time.UTC

	opts, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "matrixprobe:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := probe(ctx, opts); err != nil {
		fmt.Fprintln(os.Stderr, "matrixprobe:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string) (options, error) {
	fs := flag.NewFlagSet("matrixprobe", flag.ContinueOnError)
	sources := fs.String("sources", strings.Join(allEngines, ","), "source engines, comma-separated")
	targets := fs.String("targets", strings.Join(allEngines, ","), "target engines, comma-separated")
	tables := fs.String("tables", "", "only these probe tables, comma-separated (default all)")
	opts := options{}
	fs.StringVar(&opts.dmtPath, "dmt", "./dmt", "dmt binary to run")
	fs.StringVar(&opts.catalogDir, "catalogs", "tools/matrixprobe/catalogs", "directory of per-engine type catalogs")
	fs.StringVar(&opts.outDir, "out", "matrix-probe-out", "directory for the report, dmt configs and logs")
	fs.BoolVar(&opts.keep, "keep", false, "keep the probe databases after the run")
	fs.BoolVar(&opts.sameEngine, "same-engine", true, "also migrate each engine to itself")
	fs.DurationVar(&opts.runTimeout, "run-timeout", 5*time.Minute, "limit for one dmt run")
	fs.DurationVar(&opts.waitTimeout, "wait", 3*time.Minute, "how long to wait for the servers to accept connections")
	if err := fs.Parse(args); err != nil {
		return options{}, err
	}
	var err error
	if opts.sources, err = engineList(*sources); err != nil {
		return options{}, err
	}
	if opts.targets, err = engineList(*targets); err != nil {
		return options{}, err
	}
	if *tables != "" {
		opts.tables = map[string]bool{}
		for _, t := range strings.Split(*tables, ",") {
			opts.tables[strings.TrimSpace(t)] = true
		}
	}
	return opts, nil
}

func engineList(s string) ([]string, error) {
	var out []string
	for _, name := range strings.Split(s, ",") {
		name = strings.TrimSpace(name)
		if !slices.Contains(allEngines, name) {
			return nil, fmt.Errorf("unknown engine %q (want %s)", name, strings.Join(allEngines, ", "))
		}
		if !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out, nil
}

// shortName keeps generated database names short and readable.
var shortName = map[string]string{"mssql": "ms", "postgres": "pg", "mysql": "my", "clickhouse": "ch"}

func probe(ctx context.Context, opts options) error {
	engines := map[string]engine{}
	admins := map[string]*sql.DB{}
	defer func() {
		for _, db := range admins {
			db.Close()
		}
	}()
	for _, name := range append(slices.Clone(opts.sources), opts.targets...) {
		if _, ok := engines[name]; ok {
			continue
		}
		e, err := newEngine(name)
		if err != nil {
			return err
		}
		admin, err := connect(ctx, e, "", opts.waitTimeout)
		if err != nil {
			return err
		}
		engines[name], admins[name] = e, admin
	}

	if err := checkTableFilter(opts); err != nil {
		return err
	}

	workDir := filepath.Join(opts.outDir, "runs")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		return err
	}
	rep := report{Generated: time.Now().UTC(), DMTVersion: dmtVersion(ctx, opts.dmtPath)}

	for _, srcName := range opts.sources {
		results, err := probeSource(ctx, opts, workDir, engines, admins, srcName)
		if err != nil {
			return err
		}
		rep.Results = append(rep.Results, results...)
	}
	return rep.write(opts.outDir)
}

// connect opens database db, waiting for a server that is still starting.
func connect(ctx context.Context, e engine, db string, wait time.Duration) (*sql.DB, error) {
	conn, err := e.open(db)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(wait)
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = conn.PingContext(pingCtx)
		cancel()
		if err == nil {
			return conn, nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			conn.Close()
			return nil, fmt.Errorf("%s at %s:%d is not accepting connections (run make matrix-probe-up): %w", e.name, e.host, e.port, err)
		}
		time.Sleep(2 * time.Second)
	}
}

// probeSource builds one engine's source database and migrates it to every
// target.
func probeSource(ctx context.Context, opts options, workDir string, engines map[string]engine, admins map[string]*sql.DB, srcName string) ([]result, error) {
	src := engines[srcName]
	cat, err := loadCatalog(opts.catalogDir, srcName)
	if err != nil {
		return nil, err
	}
	tables := cat.selectTables(opts.tables)
	if len(tables) == 0 {
		return nil, nil
	}

	srcDB := "matrixprobe_" + shortName[srcName] + "_src"
	if err := src.resetDatabase(ctx, admins[srcName], srcDB); err != nil {
		return nil, err
	}
	if !opts.keep {
		defer src.dropDatabase(context.Background(), admins[srcName], srcDB)
	}
	srcConn, err := connect(ctx, src, srcDB, opts.waitTimeout)
	if err != nil {
		return nil, err
	}
	defer srcConn.Close()
	for _, stmt := range cat.Setup {
		if _, err := srcConn.ExecContext(ctx, stmt); err != nil {
			return nil, fmt.Errorf("%s setup %q: %w", srcName, stmt, err)
		}
	}
	srcValues := map[string]map[int64]any{}
	for _, t := range tables {
		if err := src.createTable(ctx, srcConn, srcDB, t); err != nil {
			return nil, err
		}
		values, err := src.readValues(ctx, srcConn, srcDB, t.Name)
		if err != nil {
			return nil, fmt.Errorf("%s: reading %s: %w", srcName, t.Name, err)
		}
		srcValues[t.Name] = values
	}

	var results []result
	for _, tgtName := range opts.targets {
		if tgtName == srcName && !opts.sameEngine {
			continue
		}
		pairResults, err := probePair(ctx, opts, workDir, src, engines[tgtName], admins[tgtName], srcDB, tables, srcValues)
		if err != nil {
			return nil, err
		}
		results = append(results, pairResults...)
	}
	return results, nil
}

// probePair migrates every probe table from src to tgt and checks each one.
// All tables go in one dmt run. If that run does not reach validation, one
// type has blocked the rest, so each table is retried in its own run.
func probePair(ctx context.Context, opts options, workDir string, src, tgt engine, tgtAdmin *sql.DB, srcDB string, tables []probeTable, srcValues map[string]map[int64]any) ([]result, error) {
	start := time.Now()
	label := shortName[src.name] + "-to-" + shortName[tgt.name]
	tgtDB := "matrixprobe_" + label
	tgtDB = strings.ReplaceAll(tgtDB, "-", "_")
	if err := tgt.resetDatabase(ctx, tgtAdmin, tgtDB); err != nil {
		return nil, err
	}
	if !opts.keep {
		defer tgt.dropDatabase(context.Background(), tgtAdmin, tgtDB)
	}

	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.Name
	}
	batch, err := runDMT(ctx, opts, workDir, src, tgt, srcDB, tgtDB, names, label)
	if err != nil {
		return nil, err
	}
	runs := map[string]dmtRun{}
	for _, name := range names {
		runs[name] = batch
	}
	if !batch.validated {
		fmt.Fprintf(os.Stderr, "%s → %s: the combined run stopped (%s); retrying each table alone\n", src.name, tgt.name, oneLine(batch.err))
		for _, name := range names {
			run, err := runDMT(ctx, opts, workDir, src, tgt, srcDB, tgtDB, []string{name}, label+"-"+name)
			if err != nil {
				return nil, err
			}
			runs[name] = run
		}
	}

	tgtConn, err := connect(ctx, tgt, tgtDB, opts.waitTimeout)
	if err != nil {
		return nil, err
	}
	defer tgtConn.Close()
	results := make([]result, 0, len(tables))
	counts := map[outcome]int{}
	for _, t := range tables {
		r := evaluate(ctx, src, tgt, tgtDB, tgtConn, t, srcValues[t.Name], runs[t.Name])
		counts[r.Outcome]++
		results = append(results, r)
	}
	fmt.Fprintf(os.Stderr, "%s → %s: %d types in %s: %s\n", src.name, tgt.name, len(tables), time.Since(start).Round(time.Second), summarizeCounts(counts))
	return results, nil
}

// evaluate checks one probe table on the target against its source values.
func evaluate(ctx context.Context, src, tgt engine, tgtDB string, tgtConn *sql.DB, t probeTable, srcValues map[int64]any, run dmtRun) result {
	r := result{Source: src.name, Target: tgt.name, Table: t.Name, SourceType: t.Type, Kind: t.Kind, Rows: len(srcValues)}
	if v, ok := run.samples[t.Name]; ok {
		r.DMTSample = v.status + ": " + v.detail
	}
	if cause, ok := run.tableErrors[t.Name]; ok {
		r.DMTError = cause
	} else if run.exitCode != 0 {
		r.DMTError = run.err
	}
	typ, err := tgt.columnType(ctx, tgtConn, tgtDB, t.Name)
	if err != nil {
		r.Outcome, r.DMTError = outcomeHarnessError, "reading target column type: "+err.Error()
		return r
	}
	r.TargetType = typ
	if typ == "" {
		r.Outcome = classify(false, nil, run, t.Name)
		return r
	}
	tgtValues, err := tgt.readValues(ctx, tgtConn, tgtDB, t.Name)
	if err != nil {
		r.Outcome, r.DMTError = outcomeHarnessError, "reading target values: "+err.Error()
		return r
	}
	r.Diffs = compareValues(srcValues, tgtValues, t.Kind, src.name, tgt.name)
	r.Outcome = classify(true, r.Diffs, run, t.Name)
	return r
}

func oneLine(s string) string {
	if s == "" {
		return "no error reported"
	}
	return truncate(strings.Join(strings.Fields(s), " "), 160)
}

// checkTableFilter rejects -tables names that no selected source catalog has,
// so a typo cannot pass for a clean run.
func checkTableFilter(opts options) error {
	if len(opts.tables) == 0 {
		return nil
	}
	known := map[string]bool{}
	for _, src := range opts.sources {
		cat, err := loadCatalog(opts.catalogDir, src)
		if err != nil {
			return err
		}
		for _, t := range cat.Tables {
			known[t.Name] = true
		}
	}
	var unknown []string
	for name := range opts.tables {
		if !known[name] {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return fmt.Errorf("-tables names no table in the %s catalogs: %s", strings.Join(opts.sources, ", "), strings.Join(unknown, ", "))
	}
	return nil
}
