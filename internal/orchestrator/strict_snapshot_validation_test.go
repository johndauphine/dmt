package orchestrator

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/checkpoint"
	"github.com/johndauphine/dmt/v5/internal/config"
	"github.com/johndauphine/dmt/v5/internal/pool"
	"github.com/johndauphine/dmt/v5/internal/source"

	_ "modernc.org/sqlite"
)

// strictSnapshotValidationSource and target override only the count APIs used
// by validation. Embedding keeps these unit tests focused on the validation
// decision rather than a full migration driver setup.
type strictSnapshotValidationSource struct {
	pool.SourcePool
	db *sql.DB
}

func (p *strictSnapshotValidationSource) DB() *sql.DB    { return p.db }
func (p *strictSnapshotValidationSource) DBType() string { return "sqlite" }
func (p *strictSnapshotValidationSource) GetRowCountExact(ctx context.Context, _, table string, _ bool) (int64, error) {
	var count int64
	err := p.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count)
	return count, err
}
func (p *strictSnapshotValidationSource) GetRowCountFast(ctx context.Context, schema, table string) (int64, error) {
	return p.GetRowCountExact(ctx, schema, table, false)
}

type strictSnapshotValidationTarget struct {
	pool.TargetPool
	db *sql.DB
}

func (p *strictSnapshotValidationTarget) DB() *sql.DB    { return p.db }
func (p *strictSnapshotValidationTarget) DBType() string { return "sqlite" }
func (p *strictSnapshotValidationTarget) GetRowCountExact(ctx context.Context, _, table string, _ bool) (int64, error) {
	var count int64
	err := p.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count)
	return count, err
}
func (p *strictSnapshotValidationTarget) GetRowCountFast(ctx context.Context, schema, table string) (int64, error) {
	return p.GetRowCountExact(ctx, schema, table, false)
}

func TestValidateStrictSnapshotUsesPinnedCountAndReportsLiveDrift(t *testing.T) {
	orch := newStrictSnapshotValidationOrchestrator(t, 6, 5, true, int64Pointer(5), "")
	result, err := orch.ValidateDetailed(context.Background())
	if err != nil {
		t.Fatalf("ValidateDetailed: %v", err)
	}
	if len(result.Rows) != 1 {
		t.Fatalf("validation rows = %d, want 1", len(result.Rows))
	}
	row := result.Rows[0]
	if row.Failed || row.SourceCount != 5 || row.TargetCount != 5 {
		t.Fatalf("snapshot validation row = %+v, want snapshot-target match", row)
	}
	if row.SnapshotRowCount == nil || *row.SnapshotRowCount != 5 ||
		row.LiveSourceCount == nil || *row.LiveSourceCount != 6 ||
		row.LiveSourceDrift == nil || *row.LiveSourceDrift != 1 {
		t.Fatalf("snapshot drift evidence = %+v, want snapshot=5 live=6 drift=+1", row)
	}
}

func TestValidateStrictSnapshotWithoutFullTableCountKeepsLiveValidation(t *testing.T) {
	// An incremental DateFilter transfer has no full-table snapshot count, so
	// it must retain the existing live source/target comparison policy.
	orch := newStrictSnapshotValidationOrchestrator(t, 6, 5, true, nil, "run-664")
	result, err := orch.ValidateDetailed(context.Background())
	if err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("ValidateDetailed error = %v, want live-count validation failure", err)
	}
	row := result.Rows[0]
	if row.SnapshotRowCount != nil || row.SourceCount != 6 || row.TargetCount != 5 {
		t.Fatalf("count-less strict validation row = %+v, want live source=6 target=5", row)
	}
}

func TestValidateNonStrictRowCountPolicyIsUnchanged(t *testing.T) {
	orch := newStrictSnapshotValidationOrchestrator(t, 6, 5, false, nil, "")
	result, err := orch.ValidateDetailed(context.Background())
	if err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("ValidateDetailed error = %v, want live-count validation failure", err)
	}
	row := result.Rows[0]
	if row.SnapshotRowCount != nil || row.SourceCount != 6 || row.TargetCount != 5 {
		t.Fatalf("non-strict validation row = %+v, want source=6 target=5", row)
	}
}

func TestValidateStrictSnapshotKeepsUpsertTargetSupersetPolicy(t *testing.T) {
	orch := newStrictSnapshotValidationOrchestrator(t, 6, 7, true, int64Pointer(5), "run-664")
	orch.config.Migration.TargetMode = "upsert"
	result, err := orch.ValidateDetailed(context.Background())
	if err != nil {
		t.Fatalf("ValidateDetailed: %v", err)
	}
	if got := result.Rows[0]; got.Failed || got.SnapshotRowCount == nil || *got.SnapshotRowCount != 5 || got.TargetCount != 7 {
		t.Fatalf("upsert snapshot validation row = %+v, want allowed target superset", got)
	}
}

func newStrictSnapshotValidationOrchestrator(
	t *testing.T,
	sourceRows, targetRows int,
	strict bool,
	snapshotCount *int64,
	validationRunID string,
) *Orchestrator {
	t.Helper()
	sourceDB := openStrictSnapshotValidationDB(t, sourceRows)
	targetDB := openStrictSnapshotValidationDB(t, targetRows)
	state, err := checkpoint.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = state.Close() })

	const runID = "run-664"
	if err := state.CreateRun(runID, "", "", nil, "", ""); err != nil {
		t.Fatal(err)
	}
	if strict {
		if err := state.SetRunStrictConsistency(runID, true); err != nil {
			t.Fatal(err)
		}
	}
	identity := checkpoint.TransferTaskIdentity{Table: "items"}
	taskID, err := state.CreateTransferTask(runID, identity)
	if err != nil {
		t.Fatal(err)
	}
	if snapshotCount != nil {
		if err := state.SaveStrictSnapshotRowCount(taskID, *snapshotCount); err != nil {
			t.Fatal(err)
		}
	}
	if err := state.MarkTransferTaskComplete(runID, identity); err != nil {
		t.Fatal(err)
	}

	return &Orchestrator{
		config: &config.Config{Migration: config.MigrationConfig{
			StrictConsistency: strict,
			TargetMode:        "drop_recreate",
		}},
		sourcePool:      &strictSnapshotValidationSource{db: sourceDB},
		targetPool:      &strictSnapshotValidationTarget{db: targetDB},
		state:           state,
		tables:          []source.Table{{Name: "items"}},
		validationRunID: validationRunID,
	}
}

func openStrictSnapshotValidationDB(t *testing.T, rows int) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= rows; id++ {
		if _, err := db.Exec(`INSERT INTO items (id) VALUES (?)`, id); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func TestLegacySampleValidationDetectsDifferentValues(t *testing.T) {
	orch := newStrictSnapshotValidationOrchestrator(t, 1, 1, false, nil, "")
	orch.config.Migration.SampleValidation = true
	orch.tables[0].PrimaryKey = []string{"id"}
	orch.tables[0].PKColumns = []source.Column{{Name: "id"}}
	orch.tables[0].Columns = []source.Column{{Name: "id"}, {Name: "label"}}
	for _, endpoint := range []struct {
		db    *sql.DB
		label string
	}{{orch.sourcePool.DB(), "source"}, {orch.targetPool.DB(), "target"}} {
		if _, err := endpoint.db.Exec("ALTER TABLE items ADD COLUMN label TEXT"); err != nil {
			t.Fatal(err)
		}
		if _, err := endpoint.db.Exec("UPDATE items SET label = ?", endpoint.label); err != nil {
			t.Fatal(err)
		}
	}
	result, err := orch.ValidateDetailed(context.Background())
	if err == nil || result.Mode != "sample" || !result.Failed || !strings.Contains(result.Deep.Tables[0].Passes[0].Detail, "1 value-mismatch") {
		t.Fatalf("legacy sample validation must fail on differing values: result=%+v, err=%v", result, err)
	}
}

func TestLegacySampleRespectsUpsertSupersetAndExplicitMode(t *testing.T) {
	orch := newStrictSnapshotValidationOrchestrator(t, 1, 2, false, nil, "")
	orch.config.Migration.TargetMode = "upsert"
	orch.config.Migration.SampleValidation = true
	orch.tables[0].PrimaryKey = []string{"id"}
	orch.tables[0].PKColumns = []source.Column{{Name: "id"}}
	orch.tables[0].Columns = []source.Column{{Name: "id"}, {Name: "label"}}
	for _, db := range []*sql.DB{orch.sourcePool.DB(), orch.targetPool.DB()} {
		if _, err := db.Exec("ALTER TABLE items ADD COLUMN label TEXT; UPDATE items SET label = 'matched' WHERE id = 1"); err != nil {
			t.Fatal(err)
		}
	}

	ctx := context.Background()
	result, err := orch.ValidateDetailed(ctx)
	if err != nil || len(result.Deep.Tables[0].Passes) != 1 || result.Deep.Tables[0].Passes[0].Status != "ok" {
		t.Fatalf("legacy sampling failed with target-only NULL: result=%+v err=%v", result, err)
	}
	orch.config.Migration.Validation.Mode = "count_only"
	result, err = orch.ValidateDetailed(ctx)
	if err != nil || result.Mode != "count_only" || len(result.Deep.Tables) != 0 {
		t.Fatalf("explicit count_only should override legacy sampling: result=%+v err=%v", result, err)
	}
	orch.config.Migration.Validation.Mode = "sample"
	result, err = orch.ValidateDetailed(ctx)
	if err != nil || len(result.Deep.Tables[0].Passes) != 2 || result.Deep.Tables[0].Passes[0].Status != "skipped" || result.Deep.Tables[0].Passes[1].Status != "ok" {
		t.Fatalf("explicit sample must skip NULL parity on a target superset: result=%+v err=%v", result, err)
	}

	logOnly := false
	orch.config.Migration.Validation.FailOnMismatch = &logOnly
	if _, err := orch.targetPool.DB().Exec("UPDATE items SET label = 'mismatch' WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	result, err = orch.ValidateDetailed(ctx)
	if err != nil || !result.Deep.HasFailure() {
		t.Fatalf("log-only mismatch must remain in results: result=%+v err=%v", result, err)
	}
	orch.tables[0].PKColumns = nil
	result, err = orch.ValidateDetailed(ctx)
	if err == nil || !result.Failed || !result.Deep.Tables[0].Passes[1].ExecutionError {
		t.Fatalf("query failure must propagate with log-only mismatch policy: result=%+v err=%v", result, err)
	}
}

func TestSampleDoesNotCompareLiveRowsAgainstClosedStrictSnapshot(t *testing.T) {
	orch := newStrictSnapshotValidationOrchestrator(t, 2, 1, true, int64Pointer(1), "run-664")
	orch.config.Migration.SampleValidation = true
	orch.tables[0].PrimaryKey = []string{"id"}
	orch.tables[0].PKColumns = []source.Column{{Name: "id"}}
	orch.tables[0].Columns = []source.Column{{Name: "id"}}
	result, err := orch.ValidateDetailed(context.Background())
	if err != nil || len(result.Deep.Tables) != 1 || result.Deep.Tables[0].Passes[0].Status != "skipped" {
		t.Fatalf("closed strict snapshot must be reported without comparing live rows: result=%+v err=%v", result, err)
	}
}
