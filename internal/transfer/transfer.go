package transfer

import (
	"context"
	"fmt"

	"github.com/johndauphine/dmt/v5/internal/config"
	"github.com/johndauphine/dmt/v5/internal/driver"
	"github.com/johndauphine/dmt/v5/internal/logging"
	"github.com/johndauphine/dmt/v5/internal/pool"
	"github.com/johndauphine/dmt/v5/internal/progress"
	"github.com/johndauphine/dmt/v5/internal/target"
)

// Execute runs a transfer job using the optimal pagination strategy.
// If tuner is non-nil, runtime parameters (writer count, checkpoint frequency,
// upsert merge chunk size) are read dynamically and writer scaling is applied
// at chunk boundaries.
func Execute(
	ctx context.Context,
	srcPool pool.SourcePool,
	tgtPool pool.TargetPool,
	cfg *config.Config,
	job Job,
	prog *progress.Tracker,
	tuner RuntimeTuner,
	writeErrorAdjuster ...WriteErrorAdjuster,
) (*TransferStats, error) {
	// Extract optional AI adjuster
	var adjuster WriteErrorAdjuster
	if len(writeErrorAdjuster) > 0 {
		adjuster = writeErrorAdjuster[0]
	}

	// Independently scheduled strict partitions require an explicit epoch whose
	// strategy shares one stable view across jobs (PostgreSQL export or SQL
	// Server database snapshot).
	if cfg.Migration.StrictConsistency && job.Partition != nil && job.StrictSnapshotEpoch == nil {
		return nil, fmt.Errorf("strict_consistency partitioned job for %s requires a shared-view migration epoch", job.Table.FullName())
	}
	if job.StrictSnapshotEpoch != nil && !cfg.Migration.StrictConsistency {
		return nil, fmt.Errorf("strict snapshot epoch for %s requires strict_consistency", job.Table.FullName())
	}

	// Track table start/end for accurate progress display
	prog.StartTable(job.Table.Name)
	defer prog.EndTable(job.Table.Name)

	mysqlBooleanKey := false
	if srcPool.DBType() == "mysql" && tgtPool.DBType() == "postgres" && job.Table.SupportsKeysetPagination() {
		if col := job.Table.GetPKColumn(); col != nil {
			mysqlBooleanKey = driver.ValueConversionType("mysql", *col) == "tinyint(1)"
		}
	}

	// Check for saved progress (chunk-level resume)
	var resumeLastPK any
	var resumeRowsDone int64
	var resumeRanges []resumeRange
	var resumeCompositeRangeState string
	var resumeCompositeRanges []compositeResumeRange
	if job.Saver != nil && job.TaskID > 0 {
		var rangeState string
		var err error
		resumeLastPK, resumeRowsDone, rangeState, err = job.Saver.GetProgress(job.TaskID)
		if err != nil {
			logging.Warn("Failed to load checkpoint for %s: %v", job.Table.Name, err)
		}
		if resumeLastPK != nil {
			logging.Debug("Resuming %s at row %d (checkpoint: %v)", job.Table.Name, resumeRowsDone, resumeLastPK)
			job.ReplayPossible = true
		}
		// Per-range watermarks (#464): only meaningful on the keyset
		// path; legacy rows (and ROW_NUMBER tasks) have none.
		if job.Table.SupportsKeysetPagination() {
			if resumeRanges = decodeKeysetRangeState(rangeState); len(resumeRanges) > 0 {
				logging.Debug("Resuming %s with %d per-range watermarks", job.Table.Name, len(resumeRanges))
			}
		}
		// Composite keyset persists its int64-preserving watermark tuple in
		// the range_state column (#616).
		resumeCompositeRangeState = rangeState
		// #667 adds a distinct versioned envelope for per-range tuple
		// watermarks. Legacy tuple arrays and integer-keyset range arrays
		// decode as nil here and retain their established resume paths.
		resumeCompositeRanges = decodeCompositeRangeState(rangeState)
		if len(resumeCompositeRanges) > 0 {
			// The envelope itself proves a prior range may have committed rows,
			// even if a foreign saver did not retain legacy last_pk. Keep replay
			// duplicate-safe rather than relying on that older side channel.
			job.ReplayPossible = true
		}

		if mysqlBooleanKey {
			resumeLastPK = mysqlBooleanCursor(resumeLastPK)
			for i := range resumeRanges {
				resumeRanges[i].lastPK = mysqlBooleanCursor(resumeRanges[i].lastPK)
				resumeRanges[i].maxPK = mysqlBooleanCursor(resumeRanges[i].maxPK)
			}
		}

		// Incremental upsert resume replays the whole changed-row window from
		// the start instead of continuing from the positional cursor (#647). A
		// row updated behind the saved PK would otherwise be skipped, and its
		// update permanently lost once the fenced watermark advanced past it.
		// Upsert is idempotent, so replaying "updated_at > T0" is safe and
		// transfers every changed row exactly once logically.
		if cfg.Migration.TargetMode == "upsert" && job.DateFilter != nil {
			if resumeLastPK != nil || len(resumeRanges) > 0 || resumeCompositeRangeState != "" {
				logging.Debug("Incremental resume for %s: replaying changed-row window from start (#647)", job.Table.Name)
			}
			resumeLastPK = nil
			resumeRowsDone = 0
			resumeRanges = nil
			resumeCompositeRangeState = ""
			resumeCompositeRanges = nil
			job.ReplayPossible = true
		}
	}

	mysqlToClickHouse := srcPool.DBType() == "mysql" && tgtPool.DBType() == "clickhouse"
	tupleKeyset := driver.TupleKeysetRoutable(&job.Table, srcPool.DBType())
	if mysqlToClickHouse && tupleKeyset &&
		(resumeLastPK != nil || len(resumeCompositeRanges) > 0 || decodeCompositeTuple(resumeCompositeRangeState) != nil) {
		return nil, fmt.Errorf("ClickHouse cannot safely replay a partial tuple-keyset transfer for %s; restart the migration", job.Table.FullName())
	}

	// A strict-consistency transfer is one stable table view, not merely a
	// different table hint. Start and pin the source transaction before any
	// target preparation so an unsupported source fails without truncating data.
	// The transaction remains open through every page and is released on return.
	if cfg.Migration.StrictConsistency {
		if job.StrictSnapshotEpoch != nil {
			if job.StrictSnapshotEpoch.queryer() == nil {
				return nil, fmt.Errorf("strict snapshot epoch for %s is unavailable", job.Table.FullName())
			}
		} else {
			workerSessions, err := strictStrategyWorkerCountForTable(
				srcPool.DBType(), job.Table, cfg.Migration.ParallelReaders, cfg.Migration.MaxSourceConnections,
			)
			if err != nil {
				return nil, err
			}
			strictCtx, releaseSnapshot, err := beginStrictSourceSnapshotForJob(ctx, srcPool, job, workerSessions)
			if err != nil {
				return nil, err
			}
			ctx = strictCtx
			defer releaseSnapshot()
		}

		// Full-table strict jobs validate against this exact count rather than a
		// later live source count. Incremental DateFilter jobs intentionally
		// skip it: their target contains a window, not the whole table (#664).
		if job.DateFilter == nil && job.Saver != nil && job.TaskID > 0 {
			snapshotCount, err := strictSnapshotRowCountWithQueryer(ctx, srcPool, job.Table, sourceQueryerForJob(ctx, srcPool.DB(), job))
			if err != nil {
				return nil, err
			}
			saver, ok := job.Saver.(interface {
				SaveStrictSnapshotRowCount(taskID, rowCount int64) error
			})
			if !ok {
				return nil, fmt.Errorf("strict_consistency task %d cannot persist its snapshot row count", job.TaskID)
			}
			if err := saver.SaveStrictSnapshotRowCount(job.TaskID, snapshotCount); err != nil {
				return nil, fmt.Errorf("persisting strict_consistency snapshot row count for %s: %w", job.Table.FullName(), err)
			}
		}
	}

	// Handle truncation based on job type (skip if resuming or in upsert mode)
	// Upsert mode: no truncation needed, upserts are idempotent
	if cfg.Migration.TargetMode != "upsert" {
		// A #667 range envelope is independently durable resume evidence. A
		// foreign/older saver can retain it while dropping legacy last_pk, so
		// treating nil last_pk as a fresh table would truncate completed ranges
		// immediately before the tuple producer correctly skips them.
		if resumeLastPK == nil && len(resumeCompositeRanges) == 0 {
			if job.Partition == nil {
				// Non-partitioned table: truncate here (no race possible).
				// A missing table is benign (defensive — the table is created
				// before transfer); any other failure (permission denied, lock
				// timeout) must be surfaced, not swallowed, or stale rows cause
				// confusing duplicate-key errors mid-transfer (#619).
				if err := tgtPool.TruncateTable(ctx, cfg.Target.Schema, job.Table.Name); err != nil {
					if isTableNotFoundError(err) {
						logging.Debug("Truncate skipped for %s: table not found (proceeding)", job.Table.Name)
					} else {
						logging.Warn("Truncate failed for %s before transfer: %v (stale rows may surface as duplicate-key errors)", job.Table.Name, err)
					}
				}
			} else {
				// A fresh partitioned table was already truncated by the
				// orchestrator. Range cleanup is required only when a retry or
				// cross-process resume may replay committed rows (#644).
				if job.Table.SupportsKeysetPagination() && (job.ReplayPossible || job.IsResume) {
					if err := cleanupPartitionDataGeneric(ctx, tgtPool, cfg.Target.Schema, &job, mysqlBooleanKey); err != nil {
						return nil, fmt.Errorf("partition replay cleanup for %s: %w", job.Table.Name, err)
					}
				}
			}
		} else if job.Table.SupportsKeysetPagination() {
			// Chunk-level resume: delete any rows written after the last
			// saved checkpoint. With per-range watermarks (#464) the
			// delete is scoped per incomplete range — ranges a previous
			// segment completed are left untouched instead of being
			// deleted and re-transferred.
			if len(resumeRanges) > 0 {
				for _, rr := range resumeRanges {
					if rr.complete || rr.lastPK == nil {
						continue
					}
					if err := cleanupPartialData(ctx, tgtPool, cfg.Target.Schema, job.Table.Name, job.Table.PrimaryKey[0], rr, mysqlBooleanKey); err != nil {
						return nil, fmt.Errorf("resume cleanup for %s: %w", job.Table.Name, err)
					}
				}
			} else {
				var maxPK any
				if job.Partition != nil {
					maxPK = job.Partition.MaxPK
				}
				if err := cleanupPartialData(ctx, tgtPool, cfg.Target.Schema, job.Table.Name, job.Table.PrimaryKey[0], resumeRange{lastPK: resumeLastPK, maxPK: maxPK}, mysqlBooleanKey); err != nil {
					return nil, fmt.Errorf("resume cleanup for %s: %w", job.Table.Name, err)
				}
			}
		}
	}

	// Build column list
	cols := make([]string, len(job.Table.Columns))
	targetCols := make([]string, len(job.Table.Columns))
	colTypes := make([]string, len(job.Table.Columns))
	colSRIDs := make([]int, len(job.Table.Columns))

	// Only sanitize identifiers when target is PostgreSQL
	isPGTarget := tgtPool.DBType() == "postgres"

	for i, c := range job.Table.Columns {
		cols[i] = c.Name
		if isPGTarget {
			targetCols[i] = target.SanitizePGIdentifier(c.Name)
		} else {
			targetCols[i] = c.Name // Preserve original case for MSSQL
		}
		colTypes[i] = driver.ValueConversionType(srcPool.DBType(), c)
		colSRIDs[i] = c.SRID // SRID from source schema (0 = unset)
	}

	// Sanitize table name for target (only for PostgreSQL)
	var targetTableName string
	if isPGTarget {
		targetTableName = target.SanitizePGIdentifier(job.Table.Name)
	} else {
		targetTableName = job.Table.Name // Preserve original case for MSSQL
	}

	// Choose pagination strategy.
	if job.Table.SupportsKeysetPagination() {
		return executeKeysetPagination(ctx, srcPool, tgtPool, cfg, job, cols, targetCols, colTypes, colSRIDs, prog, resumeLastPK, resumeRowsDone, resumeRanges, targetTableName, tuner, adjuster)
	}

	// Tuple-safe PKs not owned by the legacy parallel keyset path page via
	// tuple keyset instead of the slow ROW_NUMBER fallback (#616/#629) — but
	// only on engines whose primary keys are unique (SupportsCompositeKeyset);
	// on non-unique-key engines like ClickHouse a duplicate tuple split across
	// a chunk boundary could be skipped, so those keep ROW_NUMBER.
	// MySQL-to-ClickHouse converters only change the write payload. Its
	// tuple cursor is captured from the source row before conversion.
	// The type-exact watermark tuple is
	// restored from the range_state column (the legacy last_pk column
	// round-trips through float64 and would lose BIGINT precision).
	srcDialect := driver.GetDialect(srcPool.DBType())
	if tupleKeyset &&
		(mysqlToClickHouse || !convertersTouchPK(srcDialect, cols, colTypes, tgtPool.DBType(), job.Table.PrimaryKey)) {
		// Strict tuple ranges additionally require a strategy that supplies
		// tuple-safe worker queryers. Ineligible strategies or leading values fall
		// through to the current single-reader tuple path without changing it.
		// A pre-#667 checkpoint has one tuple watermark but no range envelope.
		// Preserve its exact single-reader resume rather than splitting from the
		// table minimum and replaying the already-copied prefix. Fresh work and
		// #667 envelopes use the parallel range path.
		if resumeLastPK == nil || len(resumeCompositeRanges) > 0 {
			if stats, used, err := executeParallelCompositeKeysetPagination(ctx, srcPool, tgtPool, cfg, job, cols, targetCols, colTypes, colSRIDs, prog, resumeCompositeRanges, resumeRowsDone, targetTableName, tuner, adjuster); used {
				return stats, err
			}
		}
		var resumeTuple []any
		tupleResumeRowsDone := resumeRowsDone
		if resumeLastPK != nil {
			resumeTuple = decodeCompositeTuple(resumeCompositeRangeState)
			if resumeTuple == nil {
				// Fall back to the (float64) last_pk tuple if range_state is
				// absent or malformed.
				if t, ok := resumeLastPK.([]any); ok {
					resumeTuple = t
				}
			}
			if resumeTuple == nil {
				// Foreign checkpoints (for example pre-#629 ROW_NUMBER row
				// offsets) are replayed from the start. Their rows_done value
				// is not a tuple watermark position, so carrying it forward
				// would overcount replay progress.
				tupleResumeRowsDone = 0
			}
		}
		return executeCompositeKeysetPagination(ctx, srcPool, tgtPool, cfg, job, cols, targetCols, colTypes, colSRIDs, prog, resumeTuple, tupleResumeRowsDone, targetTableName, tuner, adjuster)
	}

	// Fall back to ROW_NUMBER pagination for non-integer composite PKs,
	// single non-integer PKs, or no PK.
	return executeRowNumberPagination(ctx, srcPool, tgtPool, cfg, job, cols, targetCols, colTypes, colSRIDs, prog, resumeLastPK, resumeRowsDone, targetTableName, tuner, adjuster)
}
