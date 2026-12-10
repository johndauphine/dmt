package orchestrator

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/config"
)

func TestSampleValidationOnRunAndBothResumePaths(t *testing.T) {
	for _, retransfer := range []bool{false, true} {
		t.Run(fmt.Sprintf("retransfer=%v", retransfer), func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("DMT_SECRETS_FILE", filepath.Join(dir, "missing.yaml"))
			src, dst := filepath.Join(dir, "source.db"), filepath.Join(dir, "target.db")
			stateDir := filepath.Join(dir, "state")
			execSQLite := func(path, query string) {
				t.Helper()
				db, err := sql.Open("sqlite", filepath.ToSlash(path))
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err := db.Exec(query); err != nil {
					t.Fatal(err)
				}
			}
			const ddl = "CREATE TABLE kept (id INTEGER PRIMARY KEY, label TEXT); CREATE TABLE other (id INTEGER PRIMARY KEY, label TEXT);"
			execSQLite(src, ddl+"INSERT INTO kept VALUES (1,'original'); INSERT INTO other VALUES (1,'second');")
			execSQLite(dst, ddl+"INSERT INTO kept VALUES (9,NULL);")
			yaml := fmt.Sprintf("source: {type: sqlite, database: %q}\ntarget: {type: sqlite, database: %q}\nmigration: {target_mode: upsert, data_dir: %q, runtime_tuning: false, sample_validation: true}", filepath.ToSlash(src), filepath.ToSlash(dst), filepath.ToSlash(stateDir))
			makeOrchestrator := func() *Orchestrator {
				t.Helper()
				cfg, err := config.LoadBytes([]byte(yaml))
				if err != nil {
					t.Fatal(err)
				}
				orch, err := NewWithOptions(cfg, Options{ForceResume: true})
				if err != nil {
					t.Fatal(err)
				}
				return orch
			}
			orch := makeOrchestrator()
			runErr := orch.Run(t.Context())
			orch.Close()
			if runErr != nil {
				t.Fatalf("fresh upsert with target-only NULL: %v", runErr)
			}

			// Model the durable state left by a stopped attempt, with its lease
			// released and its completed transfer tasks still recorded.
			execSQLite(filepath.Join(stateDir, "migrate.db"), "UPDATE runs SET status='partial', resumable=1")

			// Keep the original row count so the successful table bypasses transfer.
			execSQLite(dst, "DELETE FROM kept WHERE id=9; UPDATE kept SET label='wrong' WHERE id=1")
			if retransfer {
				execSQLite(filepath.Join(stateDir, "migrate.db"), "UPDATE tasks SET status='failed' WHERE task_table='other'")
			}
			orch = makeOrchestrator()
			resumeErr := orch.Resume(t.Context())
			orch.Close()
			if resumeErr == nil || !strings.Contains(resumeErr.Error(), "deep validation (sample) failed") {
				t.Fatalf("resume should detect the same-count value change: %v", resumeErr)
			}
		})
	}
}
