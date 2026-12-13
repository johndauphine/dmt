package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/johndauphine/dmt/v5/internal/driver"
	"github.com/johndauphine/dmt/v5/internal/exitcodes"
	"github.com/johndauphine/dmt/v5/internal/logging"
	"github.com/johndauphine/dmt/v5/internal/pool"
	"github.com/johndauphine/dmt/v5/internal/source"
)

// TargetModeStrategy handles mode-specific table preparation and finalization.
// This interface encapsulates the differences between drop_recreate and upsert modes.
type TargetModeStrategy interface {
	// PrepareTables prepares target tables before data transfer.
	// For drop_recreate: drops and recreates tables with PKs.
	// For upsert: validates existing tables have PKs.
	PrepareTables(ctx context.Context, tables []source.Table) error

	// ShouldTruncateBeforeTransfer returns whether partitioned tables should be
	// truncated before transfer (to prevent race conditions with parallel inserts).
	ShouldTruncateBeforeTransfer() bool

	// Finalize performs post-transfer operations.
	// For drop_recreate: resets sequences, creates indexes/FKs/constraints.
	// For upsert: no-op (constraints already exist).
	Finalize(ctx context.Context, tables []source.Table) error

	// ModeName returns the name of this mode for logging.
	ModeName() string
}

// NewTargetModeStrategy creates the appropriate strategy based on config.
func NewTargetModeStrategy(targetMode string, targetPool pool.TargetPool, targetSchema string, createIndexes, createFKs, createChecks bool, sourceType, targetType string) TargetModeStrategy {
	if targetMode == "upsert" {
		return &upsertStrategy{
			targetPool:   targetPool,
			targetSchema: targetSchema,
		}
	}
	return &dropRecreateStrategy{
		targetPool:    targetPool,
		targetSchema:  targetSchema,
		createIndexes: createIndexes,
		createFKs:     createFKs,
		createChecks:  createChecks,
		sourceType:    sourceType,
		targetType:    targetType,
	}
}

// dropRecreateStrategy implements TargetModeStrategy for drop_recreate mode.
// This mode drops existing tables and recreates them from scratch.
type dropRecreateStrategy struct {
	targetPool    pool.TargetPool
	targetSchema  string
	createIndexes bool
	createFKs     bool
	createChecks  bool
	sourceType    string
	targetType    string
}

func (s *dropRecreateStrategy) ModeName() string {
	return "drop_recreate"
}

func (s *dropRecreateStrategy) ShouldTruncateBeforeTransfer() bool {
	return false // Tables are already empty after drop and recreate
}

func (s *dropRecreateStrategy) PrepareTables(ctx context.Context, tables []source.Table) error {
	logging.Debug("Creating target tables (drop and recreate)...")

	// Phase 0: Render every CREATE TABLE before dropping anything, so a
	// source type the target cannot represent leaves the target unchanged
	// (#770). Execution errors (permissions, server limits) can still occur
	// after the drops; those keep the post-drop message below.
	if err := s.planAllTables(ctx, tables); err != nil {
		return err
	}

	// Phase 1: Drop all tables in parallel (no FK dependencies since we're dropping)
	logging.Debug("  Dropping %d tables in parallel...", len(tables))
	var dropWg sync.WaitGroup
	dropErrs := make(chan error, len(tables))
	for _, t := range tables {
		dropWg.Add(1)
		go func(table source.Table) {
			defer dropWg.Done()
			if err := s.targetPool.DropTable(ctx, s.targetSchema, table.Name); err != nil {
				dropErrs <- fmt.Errorf("dropping table %s: %w", table.Name, err)
			}
		}(t)
	}
	dropWg.Wait()
	close(dropErrs)
	if err := <-dropErrs; err != nil {
		return err
	}

	// Phase 2: Create all tables with PKs in parallel
	logging.Debug("  Creating %d tables in parallel...", len(tables))
	var createWg sync.WaitGroup
	createErrs := make(chan error, len(tables))
	for _, t := range tables {
		createWg.Add(1)
		go func(table source.Table) {
			defer createWg.Done()
			opts := pool.TableOptions{
				// Indexes and constraints are created separately in Finalize
			}
			if err := s.targetPool.CreateTableWithOptions(ctx, &table, s.targetSchema, opts); err != nil {
				driver.DiagnoseSchemaError(ctx, table.Name, table.Schema, s.sourceType, s.targetType, "CREATE TABLE", err)
				createErrs <- fmt.Errorf("creating table %s: %w", table.FullName(), err)
				return
			}
			// Create PK immediately after table (PKs are part of table structure)
			if err := s.targetPool.CreatePrimaryKey(ctx, &table, s.targetSchema); err != nil {
				driver.DiagnoseSchemaError(ctx, table.Name, table.Schema, s.sourceType, s.targetType, "CREATE PRIMARY KEY", err)
				createErrs <- fmt.Errorf("creating PK for %s: %w", table.FullName(), err)
			}
		}(t)
	}
	createWg.Wait()
	close(createErrs)
	if err := <-createErrs; err != nil {
		return fmt.Errorf("drop_recreate prepare failed after dropping existing target tables; fix the DDL or permission problem and rerun drop_recreate to rebuild affected tables: %w", err)
	}

	return nil
}

// planAllTables renders each table's CREATE TABLE and reports every table that
// cannot be rendered. Writers without the planning capability skip the check.
func (s *dropRecreateStrategy) planAllTables(ctx context.Context, tables []source.Table) error {
	planner, ok := s.targetPool.(driver.CreateTablePlanner)
	if !ok {
		logging.Debug("  Skipping CREATE TABLE preflight: target writer %T cannot render DDL without executing it", s.targetPool)
		return nil
	}
	var errs []error
	for _, t := range tables {
		table := t
		if _, err := planner.PlanCreateTableDDL(&table, s.targetSchema, pool.TableOptions{}); err != nil {
			driver.DiagnoseSchemaError(ctx, table.Name, table.Schema, s.sourceType, s.targetType, "CREATE TABLE", err)
			errs = append(errs, fmt.Errorf("creating table %s: %w", table.FullName(), err))
		}
	}
	if len(errs) > 0 {
		// Rerunning cannot help until the schema or table selection changes.
		return exitcodes.NewExitError(fmt.Errorf("drop_recreate stopped before changing the target: %d of %d table(s) cannot be created on %s: %w",
			len(errs), len(tables), s.targetType, errors.Join(errs...)), exitcodes.TransferError)
	}
	return nil
}

func (s *dropRecreateStrategy) Finalize(ctx context.Context, tables []source.Table) error {
	// Phase 1: Reset sequences. Keep this serialized: shared or reused sequence
	// objects are unusual, but parallel setval/reseed calls can make the final
	// value depend on scheduling instead of table order.
	if sr, ok := s.targetPool.(driver.SequenceResetter); ok {
		logging.Debug("  Resetting sequences...")
		for _, t := range tables {
			table := t
			if err := sr.ResetSequence(ctx, s.targetSchema, &table); err != nil {
				logging.Warn("Warning: resetting sequence for %s: %v", table.Name, err)
			}
		}
	} else {
		// Capability degradation (#476): engines without sequences have
		// nothing to reset — skip the phase with one message.
		logging.Debug("  Skipping sequence reset: target engine %s has no sequence support", s.targetPool.DBType())
	}

	// Phase 2: Create indexes (if enabled) - parallel per table
	if s.createIndexes {
		totalIndexes := 0
		for _, t := range tables {
			totalIndexes += len(t.Indexes)
		}
		if totalIndexes > 0 {
			logging.Debug("  Creating %d indexes in parallel...", totalIndexes)
		}

		var idxWg sync.WaitGroup
		for _, t := range tables {
			for _, idx := range t.Indexes {
				idxWg.Add(1)
				go func(table source.Table, index source.Index) {
					defer idxWg.Done()
					if err := s.targetPool.CreateIndex(ctx, &table, &index, s.targetSchema); err != nil {
						logging.Warn("Warning: creating index %s on %s: %v", index.Name, table.Name, err)
						driver.DiagnoseSchemaError(ctx, table.Name, table.Schema, s.sourceType, s.targetType, "CREATE INDEX", err)
					}
				}(t, idx)
			}
		}
		idxWg.Wait()
	}

	// Phase 3: Create foreign keys (if enabled) - parallel per table
	if s.createFKs {
		totalFKs := 0
		for _, t := range tables {
			totalFKs += len(t.ForeignKeys)
		}
		// Capability check (#460): engines that cannot ADD CONSTRAINT
		// after CREATE TABLE (SQLite) don't implement ConstraintWriter —
		// degrade with one audited message instead of per-FK stub warnings.
		cw, hasConstraintWriter := s.targetPool.(driver.ConstraintWriter)
		if totalFKs > 0 && !hasConstraintWriter {
			logging.Warn("Skipping %d foreign keys: target engine %s does not support post-transfer constraint creation", totalFKs, s.targetPool.DBType())
		}
		if totalFKs > 0 && hasConstraintWriter {
			logging.Debug("  Creating %d foreign keys in parallel...", totalFKs)
		}

		var fkWg sync.WaitGroup
		for _, t := range tables {
			if !hasConstraintWriter {
				break
			}
			for _, fk := range t.ForeignKeys {
				fkWg.Add(1)
				go func(table source.Table, foreignKey source.ForeignKey) {
					defer fkWg.Done()
					if err := cw.CreateForeignKey(ctx, &table, &foreignKey, s.targetSchema); err != nil {
						logging.Warn("Warning: creating FK %s on %s: %v", foreignKey.Name, table.Name, err)
						driver.DiagnoseSchemaError(ctx, table.Name, table.Schema, s.sourceType, s.targetType, "CREATE FOREIGN KEY", err)
					}
				}(t, fk)
			}
		}
		fkWg.Wait()
	}

	// Phase 4: Create check constraints (if enabled) - parallel per table
	if s.createChecks {
		totalChecks := 0
		for _, t := range tables {
			totalChecks += len(t.CheckConstraints)
		}
		cw, hasConstraintWriter := s.targetPool.(driver.ConstraintWriter)
		if totalChecks > 0 && !hasConstraintWriter {
			logging.Warn("Skipping %d check constraints: target engine %s does not support post-transfer constraint creation", totalChecks, s.targetPool.DBType())
		}
		if totalChecks > 0 && hasConstraintWriter {
			logging.Debug("  Creating %d check constraints in parallel...", totalChecks)
		}

		var chkWg sync.WaitGroup
		for _, t := range tables {
			if !hasConstraintWriter {
				break
			}
			for _, chk := range t.CheckConstraints {
				chkWg.Add(1)
				go func(table source.Table, check source.CheckConstraint) {
					defer chkWg.Done()
					if err := cw.CreateCheckConstraint(ctx, &table, &check, s.targetSchema); err != nil {
						logging.Warn("Warning: creating CHECK %s on %s: %v", check.Name, table.Name, err)
						driver.DiagnoseSchemaError(ctx, table.Name, table.Schema, s.sourceType, s.targetType, "CREATE CHECK CONSTRAINT", err)
					}
				}(t, chk)
			}
		}
		chkWg.Wait()
	}

	return nil
}

// upsertStrategy implements TargetModeStrategy for upsert mode.
// This mode requires tables to already exist and performs incremental sync.
type upsertStrategy struct {
	targetPool   pool.TargetPool
	targetSchema string
}

func (s *upsertStrategy) ModeName() string {
	return "upsert"
}

func (s *upsertStrategy) ShouldTruncateBeforeTransfer() bool {
	return false // Upserts are idempotent, no truncation needed
}

func (s *upsertStrategy) PrepareTables(ctx context.Context, tables []source.Table) error {
	logging.Debug("Validating target tables (upsert mode)...")

	var sourceMissingPK []string
	var missingTables []string
	var targetMissingPK []string

	for i, t := range tables {
		logging.Debug("  [%d/%d] %s", i+1, len(tables), t.Name)

		// Validate source table has PK for upsert (required for ON CONFLICT / MERGE)
		if !t.HasPK() {
			sourceMissingPK = append(sourceMissingPK, t.Name)
			continue // Skip target checks if source has no PK
		}

		exists, err := s.targetPool.TableExists(ctx, s.targetSchema, t.Name)
		if err != nil {
			return fmt.Errorf("checking if table %s exists: %w", t.Name, err)
		}
		if !exists {
			missingTables = append(missingTables, t.Name)
		} else {
			// Table exists - verify it has a primary key (required for ON CONFLICT / MERGE)
			hasPK, err := s.targetPool.HasPrimaryKey(ctx, s.targetSchema, t.Name)
			if err != nil {
				return fmt.Errorf("checking primary key for %s: %w", t.Name, err)
			}
			if !hasPK {
				targetMissingPK = append(targetMissingPK, t.Name)
			}
		}
	}

	// Report all validation errors at once for better UX
	var validationErrors []string
	if len(sourceMissingPK) > 0 {
		validationErrors = append(validationErrors,
			fmt.Sprintf("source tables missing primary keys: %v", sourceMissingPK))
	}
	if len(missingTables) > 0 {
		validationErrors = append(validationErrors,
			fmt.Sprintf("target tables do not exist: %v", missingTables))
	}
	if len(targetMissingPK) > 0 {
		validationErrors = append(validationErrors,
			fmt.Sprintf("target tables missing primary keys: %v", targetMissingPK))
	}

	if len(validationErrors) > 0 {
		return fmt.Errorf("upsert mode validation failed - %s. "+
			"Run with target_mode: drop_recreate first to create tables, then use upsert for incremental syncs",
			strings.Join(validationErrors, "; "))
	}

	return nil
}

func (s *upsertStrategy) Finalize(ctx context.Context, tables []source.Table) error {
	// In upsert mode, tables already exist with PKs, sequences, indexes, FKs, and constraints.
	// Nothing to finalize.
	logging.Debug("  Skipping finalize (upsert mode - tables already have constraints)")
	return nil
}
