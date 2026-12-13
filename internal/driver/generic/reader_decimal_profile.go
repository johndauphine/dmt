package generic

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/johndauphine/dmt/v5/internal/driver"
)

// ProfileDecimalColumns measures unconstrained decimal columns in one scan of
// the table (#771). The catalog supplies the per-column aggregate expressions;
// engines without them report driver.ErrDecimalProfileUnsupported.
func (r *Reader) ProfileDecimalColumns(ctx context.Context, schema, table string, columns []string) (map[string]driver.DecimalProfile, error) {
	scaleExpr, digitsExpr := r.cat.Queries.DecimalMaxScale, r.cat.Queries.DecimalMaxIntegerDigits
	if scaleExpr == "" || digitsExpr == "" {
		return nil, driver.ErrDecimalProfileUnsupported
	}
	if len(columns) == 0 {
		return map[string]driver.DecimalProfile{}, nil
	}
	// Names are quoted and escaped by the dialect rather than validated:
	// a quoted name such as "Order Details" migrates like any other.
	exprs := make([]string, 0, 2*len(columns))
	for _, column := range columns {
		quoted := strings.NewReplacer("{column}", r.dialect.QuoteIdentifier(column))
		exprs = append(exprs, quoted.Replace(strings.TrimSpace(scaleExpr)), quoted.Replace(strings.TrimSpace(digitsExpr)))
	}
	query := "SELECT " + strings.Join(exprs, ", ") + " FROM " + r.dialect.QualifyTable(schema, table)

	values := make([]sql.NullInt64, len(exprs))
	dests := make([]any, len(values))
	for i := range values {
		dests[i] = &values[i]
	}
	if err := r.db.QueryRowContext(ctx, query).Scan(dests...); err != nil {
		return nil, fmt.Errorf("profiling decimal columns of %s: %w", table, err)
	}

	profiles := make(map[string]driver.DecimalProfile, len(columns))
	for i, column := range columns {
		scale, digits := values[2*i], values[2*i+1]
		profiles[column] = driver.DecimalProfile{
			MaxScale:         int(scale.Int64),
			MaxIntegerDigits: int(digits.Int64),
			HasValues:        scale.Valid,
		}
	}
	return profiles, nil
}

var _ driver.DecimalProfiler = (*Reader)(nil)
