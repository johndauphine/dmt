package driver

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/johndauphine/dmt/v5/internal/stats"
)

// Writer represents a database writer that can write data to target tables.
// This is the "Consumer" in the Reader -> Queue -> Writer pipeline.
type Writer interface {
	// Connection management
	Close()
	Ping(ctx context.Context) error
	DB() *sql.DB // Access to underlying database connection for tuning analysis

	// Schema operations
	CreateSchema(ctx context.Context, schema string) error
	CreateTable(ctx context.Context, t *Table, targetSchema string) error
	CreateTableWithOptions(ctx context.Context, t *Table, targetSchema string, opts TableOptions) error
	// AddColumn adds a nullable target column from source metadata. It should
	// be idempotent when the target column already exists.
	AddColumn(ctx context.Context, t *Table, column *Column, targetSchema string) error
	// DropColumnNotNull relaxes an existing target column from NOT NULL to
	// NULL using source column metadata for dialects that require a full type.
	DropColumnNotNull(ctx context.Context, t *Table, column *Column, targetSchema string) error
	// AlterColumnType changes an existing target column to the mapped current
	// source type. Callers are responsible for limiting this to safe changes.
	AlterColumnType(ctx context.Context, t *Table, column *Column, targetSchema string) error
	DropTable(ctx context.Context, schema, table string) error
	TruncateTable(ctx context.Context, schema, table string) error
	TableExists(ctx context.Context, schema, table string) (bool, error)

	// Constraint operations. FK and CHECK creation are optional
	// capabilities — see ConstraintWriter (#460).
	CreatePrimaryKey(ctx context.Context, t *Table, targetSchema string) error
	CreateIndex(ctx context.Context, t *Table, idx *Index, targetSchema string) error
	HasPrimaryKey(ctx context.Context, schema, table string) (bool, error)

	// Data operations
	GetRowCount(ctx context.Context, schema, table string) (int64, error)     // Tries fast first, falls back to exact
	GetRowCountFast(ctx context.Context, schema, table string) (int64, error) // Fast approximate count from system statistics
	// GetRowCountExact returns the exact row count via COUNT(*).
	// strictConsistency=true asks MSSQL drivers to drop the
	// `WITH (NOLOCK)` hint so the count is read-committed rather
	// than dirty (#253). Other drivers don't have NOLOCK semantics
	// and ignore the flag.
	GetRowCountExact(ctx context.Context, schema, table string, strictConsistency bool) (int64, error)

	// Bulk write - for drop_recreate mode. Upsert is the optional
	// Upserter capability; sequence reset is SequenceResetter (#476).
	WriteBatch(ctx context.Context, opts WriteBatchOptions) error

	// Raw SQL execution for cleanup and special operations
	// Returns the number of rows affected and any error.
	ExecRaw(ctx context.Context, query string, args ...any) (int64, error)

	// Raw SQL query for single row results (e.g., EXISTS checks)
	// dest should be a pointer to the value to scan into
	QueryRowRaw(ctx context.Context, query string, dest any, args ...any) error

	// Pool info
	MaxConns() int
	DBType() string
	PoolStats() stats.PoolStats
}

// ConstraintWriter is the optional capability of creating foreign keys
// and CHECK constraints after data transfer (#460). Engines that can only
// declare these inline at CREATE TABLE time (SQLite) simply don't
// implement it; callers type-assert and degrade with one uniform, audited
// message instead of every such engine shipping warning no-op stubs.
//
// This is the pattern for engine-specific surfaces going forward: a
// capability a new engine cannot honor must become an optional interface
// with caller-side degradation, never a silent stub.
// Upserter is the optional capability of incremental upsert writes
// (staging + MERGE / ON CONFLICT) (#476). target_mode: upsert requires
// it — the orchestrator rejects the run up front when the target engine
// lacks it, instead of failing mid-transfer.
type Upserter interface {
	UpsertBatch(ctx context.Context, opts UpsertBatchOptions) error
}

// SequenceResetter is the optional capability of resetting target
// identity/sequence values after transfer (#476). Engines without
// sequences skip the reset phase with one uniform message.
type SequenceResetter interface {
	ResetSequence(ctx context.Context, schema string, t *Table) error
}

type ConstraintWriter interface {
	CreateForeignKey(ctx context.Context, t *Table, fk *ForeignKey, targetSchema string) error
	CreateCheckConstraint(ctx context.Context, t *Table, chk *CheckConstraint, targetSchema string) error
}

// CreateTablePlanner is the optional capability of rendering a table's
// CREATE TABLE statement without executing it (#770). drop_recreate renders
// every table before dropping any, so a source type the target cannot
// represent stops the run with the target unchanged.
type CreateTablePlanner interface {
	PlanCreateTableDDL(t *Table, targetSchema string, opts TableOptions) (string, error)
}

// TableOptions contains options for table creation.
type TableOptions struct {
	// Unlogged creates an unlogged table (PostgreSQL only, for performance).
	Unlogged bool

	// SourceContext contains metadata about the source database.
	// This is passed to AI type mapper for better DDL generation.
	SourceContext *DatabaseContext

	// Note: Indexes and CHECK constraints are always created separately in Finalize,
	// not included in the initial CREATE TABLE DDL.
}

// WriteBatchOptions configures a bulk write operation.
type WriteBatchOptions struct {
	// Schema is the target schema.
	Schema string

	// Table is the target table name.
	Table string

	// Columns is the list of columns to write.
	Columns []string

	// ColumnTypes contains the data types for each column when known.
	ColumnTypes []string

	// Rows is the data to write.
	Rows [][]any

	// BatchSize overrides the writer's default batch size for this call.
	// If 0, the writer uses its configured default.
	BatchSize int

	// OrderColumns hints that rows arrive sorted by these columns (ascending).
	// Drivers that support ordered bulk inserts (e.g., MSSQL BCP ORDER hint)
	// can use this to skip sorting, improving insert performance.
	OrderColumns []string

	// IdempotentOnDup, when true, makes the writer skip rows whose PK
	// already exists in the target instead of erroring (#227). This is
	// used during resume of ROW_NUMBER-paged tables, where the same chunk
	// may be replayed because the per-table checkpoint lags acked rows
	// by up to CheckpointFrequency-1 chunks. The driver-specific shapes:
	//   - Postgres: temp staging table + COPY + INSERT...SELECT...ON CONFLICT DO NOTHING.
	//   - MySQL:    INSERT ... ON DUPLICATE KEY UPDATE <pk> = <pk> (no-op assignment).
	//   - MSSQL:    staging + MERGE with WHEN NOT MATCHED THEN INSERT only.
	// Semantics are insert-only: an already-present row is a silent no-op,
	// not an upsert. Replayed already-committed rows must not overwrite
	// the target with changed source values.
	IdempotentOnDup bool

	// PKColumns is the list of primary key columns. Required when
	// IdempotentOnDup is true so the writer knows what to conflict on.
	PKColumns []string

	// WriterID identifies this writer for per-writer staging table isolation.
	// Used by the IdempotentOnDup paths in PG/MSSQL to namespace temp tables
	// across parallel writers. Ignored when IdempotentOnDup is false.
	WriterID int

	// PartitionID is included in PG/MSSQL idempotent staging table names so
	// concurrent partitions on the same writer connection don't collide.
	// Ignored when IdempotentOnDup is false. Optional even when IdempotentOnDup
	// is true (single-job non-partitioned ROW_NUMBER tables pass nil).
	PartitionID *int
}

// PartialWriteError reports that a bulk write to a non-transactional target
// (e.g. MySQL, which autocommits each sub-batch) failed after Committed rows of
// the chunk had already been durably written. Callers that retry the chunk MUST
// resume after the committed prefix — re-writing from row 0 duplicates the
// committed rows, since drop_recreate has no primary key on the target during
// transfer to absorb them (#541). Transactional targets roll the whole chunk
// back on failure and never produce this error.
type PartialWriteError struct {
	// Committed is the number of leading rows of the chunk that committed
	// before the failure (i.e. the offset to resume the retry from).
	Committed int
	// Err is the underlying write error.
	Err error
}

func (e *PartialWriteError) Error() string {
	return fmt.Sprintf("write failed after %d committed rows: %v", e.Committed, e.Err)
}

func (e *PartialWriteError) Unwrap() error { return e.Err }

// UpsertBatchOptions configures an upsert operation.
type UpsertBatchOptions struct {
	// Schema is the target schema.
	Schema string

	// Table is the target table name.
	Table string

	// Columns is the list of columns to upsert.
	Columns []string

	// ColumnTypes contains the data types for each column.
	ColumnTypes []string

	// ColumnSRIDs contains the SRID for spatial columns (0 for non-spatial).
	ColumnSRIDs []int

	// PKColumns is the list of primary key columns for conflict detection.
	PKColumns []string

	// Rows is the data to upsert.
	Rows [][]any

	// BatchSize overrides the writer's default batch size for this call.
	// If 0, the writer uses its configured default.
	BatchSize int

	// WriterID identifies this writer for per-writer staging table isolation.
	WriterID int

	// PartitionID identifies the partition being written (for cleanup).
	PartitionID *int
}
