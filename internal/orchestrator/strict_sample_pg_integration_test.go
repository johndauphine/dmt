package orchestrator

import (
	"bytes"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/johndauphine/dmt/v5/internal/config"
	"github.com/johndauphine/dmt/v5/internal/logging"
)

// TestStrictMigrationScopeSamplesPostgresTransferSnapshot pins the PR #745
// review fix: PostgreSQL opens its migration snapshot inside the transfer
// runner, so a fresh run must keep that epoch open through validation instead
// of reporting every deep pass as skipped because the snapshot was closed.
func TestStrictMigrationScopeSamplesPostgresTransferSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test; -short set")
	}
	const dsn = "postgres://postgres:TestPass2024@localhost:5432/postgres?sslmode=disable"
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		if os.Getenv("PG_REQUIRED") == "1" {
			t.Fatalf("postgres required but not reachable: %v", err)
		}
		t.Skipf("postgres not reachable: %v", err)
	}

	schema := fmt.Sprintf("dmt_strict_sample_%d", time.Now().UnixNano())
	if _, err := db.Exec(fmt.Sprintf(`CREATE SCHEMA %s;
		CREATE TABLE %s.items (id INTEGER PRIMARY KEY, label TEXT);
		INSERT INTO %s.items SELECT g, 'row ' || g FROM generate_series(1, 50) g;`, schema, schema, schema)); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + schema + " CASCADE")

	dir := t.TempDir()
	t.Setenv("DMT_SECRETS_FILE", filepath.Join(dir, "missing.yaml"))
	yaml := fmt.Sprintf(`source: {type: postgres, host: localhost, port: 5432, database: postgres, user: postgres, password: TestPass2024, schema: %s, ssl_mode: disable}
target: {type: sqlite, database: %q}
migration:
  target_mode: drop_recreate
  runtime_tuning: false
  data_dir: %q
  strict_consistency: true
  strict_consistency_scope: migration
  validation: {mode: sample, sample_rows: 20}
`, schema, filepath.ToSlash(filepath.Join(dir, "target.db")), filepath.ToSlash(filepath.Join(dir, "state")))
	cfg, err := config.LoadBytes([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	orch, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer orch.Close()

	var logs bytes.Buffer
	logging.SetOutput(&logs)
	defer logging.SetOutput(os.Stderr)

	if err := orch.Run(t.Context()); err != nil {
		t.Fatalf("strict migration-scope run failed: %v\n%s", err, logs.String())
	}
	out := logs.String()
	if strings.Contains(out, "SKIP ") || strings.Contains(out, "snapshot the transfer read is closed") {
		t.Fatalf("deep validation was skipped instead of sampling the transfer snapshot:\n%s", out)
	}
	if !strings.Contains(out, "sample_row") {
		t.Fatalf("expected a sample_row pass in the validation report:\n%s", out)
	}
}
