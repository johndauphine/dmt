package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/johndauphine/dmt/v5/internal/driver"
	"github.com/johndauphine/dmt/v5/internal/exitcodes"
	"github.com/johndauphine/dmt/v5/internal/logging"
	"github.com/johndauphine/dmt/v5/internal/pool"
	"github.com/johndauphine/dmt/v5/internal/source"
	"github.com/johndauphine/dmt/v5/internal/typemap"
)

// decimalLimits describes a target's DECIMAL type: the most total digits,
// the most fractional digits, and the scale SMT gives an unconstrained source
// decimal when nothing better is known.
type decimalLimits struct {
	maxPrecision int
	maxScale     int
	defaultScale int
}

// unconstrainedDecimalTargets lists targets with no unconstrained decimal
// type. SMT renders an unconstrained source decimal there as
// DECIMAL(maxPrecision, defaultScale), which cannot hold every value (#771).
var unconstrainedDecimalTargets = map[string]decimalLimits{
	typemap.DialectMSSQL: {maxPrecision: 38, maxScale: 38, defaultScale: 18},
	typemap.DialectMySQL: {maxPrecision: 65, maxScale: 30, defaultScale: 30},
}

// fitDecimalShape picks the DECIMAL(p,s) for a profiled column. The scale stays
// as close to the target's default as the data allows: at least the data's
// largest scale, and small enough to leave room for its largest integer part.
// It reports false when no DECIMAL on the target can hold every value.
func fitDecimalShape(profile driver.DecimalProfile, limits decimalLimits) (driver.DecimalShape, bool) {
	maxFitScale := min(limits.maxScale, limits.maxPrecision-profile.MaxIntegerDigits)
	if profile.MaxScale > maxFitScale {
		return driver.DecimalShape{}, false
	}
	scale := min(max(limits.defaultScale, profile.MaxScale), maxFitScale)
	return driver.DecimalShape{Precision: limits.maxPrecision, Scale: scale}, true
}

// fitUnconstrainedDecimals sizes every unconstrained decimal column for a
// target that has no unconstrained decimal type, before any table is created
// (#771). Columns whose data fits the target's default shape keep it. When no
// DECIMAL can hold a column's data, the run stops with the target unchanged.
func fitUnconstrainedDecimals(ctx context.Context, src pool.SourcePool, sourceType, targetType string, tables []source.Table) error {
	limits, ok := unconstrainedDecimalTargets[driver.Canonicalize(targetType)]
	if !ok {
		return nil
	}
	sourceDialect := driver.Canonicalize(sourceType)

	var unfit []string
	for ti := range tables {
		table := &tables[ti]
		columns := unconstrainedDecimalColumns(table, sourceDialect)
		if len(columns) == 0 {
			continue
		}
		profiler, ok := src.(driver.DecimalProfiler)
		if !ok {
			warnUnprofiledDecimals(table, columns, targetType, limits, fmt.Sprintf("source reader %T cannot measure them", src))
			continue
		}
		names := make([]string, len(columns))
		for i, ci := range columns {
			names[i] = table.Columns[ci].Name
		}
		logging.Info("Measuring unconstrained decimal column(s) %s of %s to size them for %s (one table scan)",
			strings.Join(names, ", "), table.FullName(), targetType)
		profiles, err := profiler.ProfileDecimalColumns(ctx, table.Schema, table.Name, names)
		if errors.Is(err, driver.ErrDecimalProfileUnsupported) {
			warnUnprofiledDecimals(table, columns, targetType, limits, sourceType+" cannot measure them")
			continue
		}
		if err != nil {
			return fmt.Errorf("sizing unconstrained decimal columns before creating tables: %w", err)
		}

		for _, ci := range columns {
			column := &table.Columns[ci]
			profile := profiles[column.Name]
			if !profile.HasValues {
				continue
			}
			shape, ok := fitDecimalShape(profile, limits)
			if !ok {
				unfit = append(unfit, fmt.Sprintf("%s.%s needs %d integer and %d fractional digits",
					table.FullName(), column.Name, profile.MaxIntegerDigits, profile.MaxScale))
				continue
			}
			if shape.Scale == limits.defaultScale {
				continue
			}
			column.FittedDecimal = &shape
			logging.Info("Column %s.%s: unconstrained %s sized to DECIMAL(%d,%d) on %s to hold its data (up to %d integer and %d fractional digits)",
				table.FullName(), column.Name, column.DataType, shape.Precision, shape.Scale, targetType,
				profile.MaxIntegerDigits, profile.MaxScale)
		}
	}
	if len(unfit) > 0 {
		// Rerunning cannot help until the data or the table selection changes.
		return exitcodes.NewExitError(fmt.Errorf(
			"drop_recreate stopped before changing the target: %d unconstrained decimal column(s) hold values no %s DECIMAL can store (at most %d digits, %d after the point): %s",
			len(unfit), targetType, limits.maxPrecision, limits.maxScale, strings.Join(unfit, "; ")), exitcodes.TransferError)
	}
	return nil
}

// unconstrainedDecimalColumns returns the indexes of decimal columns declared
// without a precision.
func unconstrainedDecimalColumns(table *source.Table, sourceDialect string) []int {
	var indexes []int
	for i, column := range table.Columns {
		if column.Precision > 0 {
			continue
		}
		ct := typemap.ToCanonical(typemap.ColumnInfo{
			UDTName: strings.ToLower(column.DataType), DataType: column.FullDataType,
		}, sourceDialect)
		if ct.Kind == typemap.KindDecimal {
			indexes = append(indexes, i)
		}
	}
	return indexes
}

func warnUnprofiledDecimals(table *source.Table, columns []int, targetType string, limits decimalLimits, reason string) {
	for _, ci := range columns {
		logging.Warn("Column %s.%s: unconstrained decimal will be created as DECIMAL(%d,%d) on %s without checking the data (%s); values that do not fit will fail during transfer",
			table.FullName(), table.Columns[ci].Name, limits.maxPrecision, limits.defaultScale, targetType, reason)
	}
}
