package orchestrator

import (
	"fmt"

	"github.com/johndauphine/dmt/v5/internal/smtddl"
	"github.com/johndauphine/dmt/v5/internal/source"
)

func (o *Orchestrator) validateCrossEngineSchema(tables []source.Table) error {
	if o.sourcePool.DBType() != "clickhouse" || o.targetPool.DBType() != "mysql" {
		return nil
	}
	for _, table := range tables {
		for _, column := range table.Columns {
			if err := smtddl.ValidateClickHouseMySQLDecimal(column.DataType); err != nil {
				return fmt.Errorf("%s.%s: %w", table.Name, column.Name, err)
			}
		}
	}
	return nil
}
