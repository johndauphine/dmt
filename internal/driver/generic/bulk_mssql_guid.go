package generic

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
)

// SQL Server bulk copy accepts a uniqueidentifier only as its 16 wire bytes,
// so UUID text from another engine (PostgreSQL uuid, or a SQL Server GUID the
// shared value converters already rendered as text) is rejected with
// "invalid type for Guid column: string" (#767). The conversion is keyed on
// the destination column's actual type, not the source type: an upsert can
// load UUIDs into an existing nvarchar(36) column, where text is correct and
// GUID bytes would corrupt the value.

// mssqlGUIDTargetColumns reports which of cols are uniqueidentifier columns of
// the table named by objectName. It returns nil without querying unless a
// source column is a UUID type, so tables without GUIDs pay nothing.
func mssqlGUIDTargetColumns(ctx context.Context, conn *sql.Conn, objectName string, tempTable bool,
	cols, sourceTypes []string) ([]bool, error) {
	if !hasUUIDSourceColumn(sourceTypes) {
		return nil, nil
	}
	query := `SELECT c.name FROM sys.columns c
		JOIN sys.types t ON t.user_type_id = c.user_type_id
		WHERE c.object_id = OBJECT_ID(@p1) AND t.name = 'uniqueidentifier'`
	if tempTable {
		query = `SELECT c.name FROM tempdb.sys.columns c
		JOIN tempdb.sys.types t ON t.user_type_id = c.user_type_id
		WHERE c.object_id = OBJECT_ID('tempdb..' + @p1) AND t.name = 'uniqueidentifier'`
	}
	rows, err := conn.QueryContext(ctx, query, objectName)
	if err != nil {
		return nil, fmt.Errorf("reading uniqueidentifier columns of %s: %w", objectName, err)
	}
	defer rows.Close()
	guidNames := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		guidNames[strings.ToLower(name)] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(guidNames) == 0 {
		return nil, nil
	}
	guidCols := make([]bool, len(cols))
	for i, col := range cols {
		guidCols[i] = guidNames[strings.ToLower(col)]
	}
	return guidCols, nil
}

func hasUUIDSourceColumn(sourceTypes []string) bool {
	for _, typ := range sourceTypes {
		switch normalizeColumnType(typ) {
		case "uuid", "uniqueidentifier":
			return true
		}
	}
	return false
}

// convertGUIDsForBulkCopy replaces UUID text in uniqueidentifier columns with
// SQL Server's wire bytes. Values that are already 16 bytes pass through.
// Text that is not a UUID is an error rather than a guess; cols names the
// row's columns for that error.
func convertGUIDsForBulkCopy(row []any, cols []string, guidCols []bool) error {
	for i, isGUID := range guidCols {
		if !isGUID || i >= len(row) {
			continue
		}
		var text string
		switch v := row[i].(type) {
		case string:
			text = v
		case []byte:
			if len(v) == 16 {
				continue
			}
			text = string(v)
		default:
			continue
		}
		wire, err := mssqlGUIDWireBytes(text)
		if err != nil {
			if i < len(cols) {
				return fmt.Errorf("column %s: %w", cols[i], err)
			}
			return err
		}
		row[i] = wire
	}
	return nil
}

// mssqlGUIDWireBytes parses canonical UUID text (optionally braced) into the
// mixed-endian layout SQL Server stores: the first three groups are
// little-endian, the last two keep their textual byte order.
func mssqlGUIDWireBytes(text string) ([]byte, error) {
	s := strings.TrimSuffix(strings.TrimPrefix(text, "{"), "}")
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return nil, fmt.Errorf("value %q is not a UUID for a uniqueidentifier column", text)
	}
	raw, err := hex.DecodeString(s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36])
	if err != nil {
		return nil, fmt.Errorf("value %q is not a UUID for a uniqueidentifier column: %w", text, err)
	}
	for _, group := range [][2]int{{0, 4}, {4, 6}, {6, 8}} {
		b := raw[group[0]:group[1]]
		for l, r := 0, len(b)-1; l < r; l, r = l+1, r-1 {
			b[l], b[r] = b[r], b[l]
		}
	}
	return raw, nil
}
