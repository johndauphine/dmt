package transfer

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/config"
	"github.com/johndauphine/dmt/v5/internal/driver"
	"github.com/johndauphine/dmt/v5/internal/progress"
)

func TestExecuteMySQLClickHouseTupleKeyset(t *testing.T) {
	const d0 = "9007199254740993.1250"
	const d1 = "9007199254740993.1251"
	const d2 = "9007199254740993.1252"

	for _, tc := range []struct {
		name string
		keys []driver.Column
		rows [][]any
	}{
		{"text", []driver.Column{{Name: "code", DataType: "varchar"}}, [][]any{{"alpha", int64(11)}, {"beta", int64(12)}, {"é", int64(13)}}},
		{"decimal", []driver.Column{{Name: "amount", DataType: "decimal"}}, [][]any{{d0, int64(11)}, {d1, int64(12)}, {d2, int64(13)}}},
		{"composite", []driver.Column{{Name: "code", DataType: "varchar"}, {Name: "amount", DataType: "decimal"}}, [][]any{
			{"alpha", d0, int64(11)}, {"alpha", d1, int64(12)}, {"beta", d2, int64(13)},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "source.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			table := clickHouseTupleTestTable(tc.keys, int64(len(tc.rows)))
			// These positive fixed-scale decimal strings sort in numeric order.
			// TEXT affinity keeps the fixture exact above 2^53.
			var definitions []string
			for _, key := range table.PrimaryKey {
				definitions = append(definitions, key+" TEXT NOT NULL")
			}
			definitions = append(definitions, "payload INTEGER NOT NULL", "PRIMARY KEY ("+strings.Join(table.PrimaryKey, ",")+")")
			if _, err := db.Exec("CREATE TABLE items (" + strings.Join(definitions, ",") + ")"); err != nil {
				t.Fatal(err)
			}
			placeholders := strings.TrimSuffix(strings.Repeat("?,", len(table.Columns)), ",")
			for i := len(tc.rows) - 1; i >= 0; i-- {
				if _, err := db.Exec("INSERT INTO items VALUES ("+placeholders+")", tc.rows[i]...); err != nil {
					t.Fatal(err)
				}
			}

			src := &mysqlTupleSourcePool{keysetRuntimeSourcePool{db: db}}
			target := &clickHouseTupleTestTarget{}
			saver := &keysetRuntimeProgressSaver{}
			stats, err := Execute(context.Background(), src, target, clickHouseTupleTestConfig(),
				Job{Table: table, TaskID: 1, Saver: saver}, progress.New(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if stats.Rows != int64(len(tc.rows)) || target.batchCount != len(tc.rows) || !reflect.DeepEqual(target.rows, tc.rows) {
				t.Fatalf("transferred %d rows in %d batches: %#v; want one batch per row in %#v", stats.Rows, target.batchCount, target.rows, tc.rows)
			}

			last, ok := saver.last()
			if !ok || last.rowsDone != int64(len(tc.rows)) {
				t.Fatalf("final checkpoint = %#v; want %d rows", last, len(tc.rows))
			}
			for _, save := range saver.saves {
				if save.rowsDone < 1 || save.rowsDone > int64(len(tc.rows)) {
					t.Fatalf("checkpoint row count = %d", save.rowsDone)
				}
				want := tc.rows[save.rowsDone-1][:len(tc.keys)]
				if got := decodeCompositeTuple(save.rangeState); !reflect.DeepEqual(got, want) || !reflect.DeepEqual(save.lastPK, want) {
					t.Fatalf("checkpoint at row %d = %#v / %#v; want exact tuple %#v", save.rowsDone, save.lastPK, got, want)
				}
			}
		})
	}
}

func TestExecuteMySQLClickHouseRejectsPartialTupleResumeBeforeTargetChanges(t *testing.T) {
	textKey := []driver.Column{{Name: "code", DataType: "varchar"}}
	legacyTuple := []any{"alpha"}
	rangeTuple := []any{int64(1), "alpha"}
	for _, tc := range []struct {
		name   string
		keys   []driver.Column
		lastPK any
		state  string
	}{
		{"legacy tuple", textKey, legacyTuple, encodeCompositeTuple(legacyTuple)},
		{"legacy tuple without last_pk", textKey, nil, encodeCompositeTuple(legacyTuple)},
		{"range envelope without last_pk", []driver.Column{{Name: "grp", DataType: "int"}, {Name: "code", DataType: "varchar"}}, nil,
			encodeCompositeRangeState([]compositeResumeRange{{min: 1, max: 2, minInclusive: true, tuple: rangeTuple}})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := clickHouseTupleTestTable(tc.keys, 2)
			src := &mysqlTupleSourcePool{}
			target := &clickHouseTupleTestTarget{}
			saver := &foreignTupleProgressSaver{resumeLastPK: tc.lastPK, resumeRowsDone: 1, rangeState: tc.state}
			_, err := Execute(context.Background(), src, target, clickHouseTupleTestConfig(),
				Job{Table: table, TaskID: 1, Saver: saver, IsResume: true}, progress.New(), nil)
			if err == nil || !strings.Contains(err.Error(), "cannot safely replay a partial tuple-keyset transfer") {
				t.Fatalf("Execute error = %v; want partial tuple replay rejection", err)
			}
			if target.batchCount != 0 || target.truncates != 0 || target.rawCalls != 0 {
				t.Fatalf("target changed during rejected resume: %d writes, %d truncates, %d raw queries", target.batchCount, target.truncates, target.rawCalls)
			}
		})
	}
}

func clickHouseTupleTestTable(keys []driver.Column, rows int64) driver.Table {
	table := driver.Table{Name: "items", RowCount: rows, EstimatedRowSize: 64}
	table.Columns = append(append([]driver.Column(nil), keys...), driver.Column{Name: "payload", DataType: "int"})
	for _, key := range keys {
		table.PrimaryKey = append(table.PrimaryKey, key.Name)
	}
	table.PopulatePKColumns()
	return table
}

func clickHouseTupleTestConfig() *config.Config {
	return &config.Config{Migration: config.MigrationConfig{
		ChunkSize: 1, ParallelReaders: 1, WriteAheadWriters: 1, TargetMode: "drop_recreate", CheckpointFrequency: 1,
	}}
}

type clickHouseTupleTestTarget struct {
	keysetRuntimeTargetPool
	rows       [][]any
	batchCount int
	truncates  int
	rawCalls   int
}

func (*clickHouseTupleTestTarget) DBType() string { return "clickhouse" }

func (p *clickHouseTupleTestTarget) WriteBatch(_ context.Context, opts driver.WriteBatchOptions) error {
	p.batchCount++
	for _, row := range opts.Rows {
		p.rows = append(p.rows, append([]any(nil), row...))
	}
	return nil
}

func (p *clickHouseTupleTestTarget) TruncateTable(context.Context, string, string) error {
	p.truncates++
	return nil
}

func (p *clickHouseTupleTestTarget) ExecRaw(context.Context, string, ...any) (int64, error) {
	p.rawCalls++
	return 0, nil
}
