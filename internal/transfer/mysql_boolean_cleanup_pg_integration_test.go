package transfer

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/johndauphine/dmt/v5/internal/config"
	"github.com/johndauphine/dmt/v5/internal/driver"
	"github.com/johndauphine/dmt/v5/internal/progress"
)

// The deletion is executed by PostgreSQL, including parameter encoding and
// the casts for both target types. Only the source and transfer writer are
// fixtures so the regression needs just one database service.
func TestExecuteMySQLBooleanResumeCleanupPostgres(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test; -short set")
	}
	db, err := sql.Open("pgx", "postgres://postgres:TestPass2024@127.0.0.1:5432/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		if os.Getenv("PG_REQUIRED") == "1" {
			t.Fatalf("postgres required but not reachable: %v", err)
		}
		t.Skipf("postgres not reachable: %v", err)
	}

	schema := fmt.Sprintf("dmt761_%d", time.Now().UnixNano())
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		dropCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := db.ExecContext(dropCtx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop fixture schema: %v", err)
		}
	})

	srcDB, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "source.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srcDB.Close() })
	if _, err := srcDB.ExecContext(ctx, "CREATE TABLE flags (flag INTEGER PRIMARY KEY); INSERT INTO flags VALUES (0), (1)"); err != nil {
		t.Fatal(err)
	}
	src := &mysqlTupleSourcePool{keysetRuntimeSourcePool{db: srcDB}}
	table := driver.Table{
		Name: "flags", Columns: []driver.Column{{Name: "flag", DataType: "tinyint", FullDataType: "tinyint(1)"}},
		PrimaryKey: []string{"flag"}, RowCount: 2, EstimatedRowSize: 16,
	}
	table.PopulatePKColumns()
	cfg := &config.Config{Target: config.TargetConfig{Schema: schema}, Migration: config.MigrationConfig{
		ChunkSize: 1, ParallelReaders: 1, WriteAheadWriters: 1, TargetMode: "drop_recreate", CheckpointFrequency: 1,
	}}

	for _, targetType := range []struct {
		name, values  string
		wantRemaining []string
	}{
		{"boolean", "(false), (true)", []string{"false"}},
		{"smallint", "(-1), (0), (1), (2)", []string{"-1", "0", "2"}},
	} {
		t.Run(targetType.name, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				minPK    int64
				lastPK   any
				rowsDone int64
				ranges   []readerCheckpointState
			}{
				{name: "legacy boolean checkpoint", lastPK: false, rowsDone: 1},
				{name: "bounded boolean range", lastPK: false, rowsDone: 1, ranges: []readerCheckpointState{{lastPK: false, maxPK: true}}},
				{name: "inclusive restored range", lastPK: false, rowsDone: 1, ranges: []readerCheckpointState{
					{lastPK: false, maxPK: false, complete: true},
					{lastPK: true, maxPK: true, lastPKInclusive: true},
				}},
				{name: "inclusive partition retry", minPK: 1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					fq := schema + ".flags"
					statements := []string{"DROP TABLE IF EXISTS " + fq,
						"CREATE TABLE " + fq + " (flag " + targetType.name + " PRIMARY KEY)",
						"INSERT INTO " + fq + " VALUES " + targetType.values}
					for _, stmt := range statements {
						if _, err := db.ExecContext(ctx, stmt); err != nil {
							t.Fatal(err)
						}
					}

					target := &postgresBooleanCleanupTestTarget{db: db}
					saver := &foreignTupleProgressSaver{resumeLastPK: tc.lastPK, resumeRowsDone: tc.rowsDone, rangeState: encodeKeysetRangeState(tc.ranges)}
					partition := &driver.Partition{PartitionID: 1, MinPK: tc.minPK, MaxPK: int64(1), RowCount: 2 - tc.minPK}
					stats, err := Execute(ctx, src, target, cfg, Job{
						Table: table, TaskID: 1, Partition: partition, Saver: saver, IsResume: true,
					}, progress.New(), nil)
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(target.flags, []any{true}) || stats.Rows != tc.rowsDone+1 {
						t.Fatalf("replayed flags = %#v, total rows = %d; want only true replayed", target.flags, stats.Rows)
					}

					rows, err := db.QueryContext(ctx, "SELECT flag::text FROM "+fq+" AS target_flags ORDER BY target_flags.flag")
					if err != nil {
						t.Fatal(err)
					}
					defer rows.Close()
					var remaining []string
					for rows.Next() {
						var flag string
						if err := rows.Scan(&flag); err != nil {
							t.Fatal(err)
						}
						remaining = append(remaining, flag)
					}
					if err := rows.Err(); err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(remaining, targetType.wantRemaining) {
						t.Fatalf("keys remaining after cleanup = %v; want %v", remaining, targetType.wantRemaining)
					}
				})
			}
		})
	}
}

type postgresBooleanCleanupTestTarget struct {
	keysetRuntimeTargetPool
	db    *sql.DB
	flags []any
}

func (*postgresBooleanCleanupTestTarget) DBType() string { return "postgres" }

func (p *postgresBooleanCleanupTestTarget) ExecRaw(ctx context.Context, query string, args ...any) (int64, error) {
	result, err := p.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (p *postgresBooleanCleanupTestTarget) WriteBatch(_ context.Context, opts driver.WriteBatchOptions) error {
	for _, row := range opts.Rows {
		p.flags = append(p.flags, row[0])
	}
	return nil
}
