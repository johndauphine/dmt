package driver

import (
	"fmt"
	"strings"
	"time"
	"unsafe"
)

// Table represents a database table with its metadata.
type Table struct {
	Schema           string            `json:"schema"`
	Name             string            `json:"name"`
	Columns          []Column          `json:"columns"`
	PrimaryKey       []string          `json:"primary_key"`
	PKColumns        []Column          `json:"pk_columns"` // Full column metadata for PKs
	RowCount         int64             `json:"row_count"`
	EstimatedRowSize int64             `json:"estimated_row_size"` // Average bytes per row from system stats
	DateColumn       string            `json:"date_column,omitempty"`
	DateColumnType   string            `json:"date_column_type,omitempty"`
	Indexes          []Index           `json:"indexes"`
	ForeignKeys      []ForeignKey      `json:"foreign_keys"`
	CheckConstraints []CheckConstraint `json:"check_constraints"`
}

// FullName returns the fully qualified table name (schema.table).
func (t *Table) FullName() string {
	return t.Schema + "." + t.Name
}

// HasPK returns true if the table has a primary key.
func (t *Table) HasPK() bool {
	return len(t.PrimaryKey) > 0
}

// HasSinglePK returns true if table has a single-column primary key.
func (t *Table) HasSinglePK() bool {
	return len(t.PrimaryKey) == 1
}

// IsLarge returns true if the table exceeds the large table threshold.
func (t *Table) IsLarge(threshold int64) bool {
	return t.RowCount > threshold
}

// PopulatePKColumns fills PKColumns with full column metadata from Columns.
// Call this after both PrimaryKey and Columns are populated.
func (t *Table) PopulatePKColumns() {
	t.PKColumns = nil // Reset
	for _, pkCol := range t.PrimaryKey {
		for _, col := range t.Columns {
			if col.Name == pkCol {
				t.PKColumns = append(t.PKColumns, col)
				break
			}
		}
	}
}

// SupportsKeysetPagination returns true if the table can use keyset pagination.
// This requires a single-column integer primary key.
func (t *Table) SupportsKeysetPagination() bool {
	if len(t.PKColumns) != 1 {
		return false
	}
	pkType := strings.ToLower(t.PKColumns[0].DataType)
	// SQL Server / MySQL types
	if pkType == "int" || pkType == "bigint" || pkType == "smallint" || pkType == "tinyint" {
		return true
	}
	// PostgreSQL types (data_type names)
	if pkType == "integer" || pkType == "serial" || pkType == "bigserial" || pkType == "smallserial" {
		return true
	}
	// PostgreSQL internal types (udt_name values)
	if pkType == "int4" || pkType == "int8" || pkType == "int2" {
		return true
	}
	// NUMBER type with scale 0 is integer
	if pkType == "number" && t.PKColumns[0].Scale == 0 {
		return true
	}
	return false
}

// tupleKeysetTextTypes are text-family column types whose keyset comparison
// is collation-consistent (#629): the pagination query runs entirely on the
// source, the comparison and ORDER BY both resolve to the column's implicit
// collation, and PK uniqueness is enforced under that same collation — so
// two distinct PK values can never compare equal and strict-`>` paging can
// neither skip nor duplicate rows. Empirically verified on MySQL 8
// (utf8mb4_0900_ai_ci) and PostgreSQL with dmt's exact driver stack.
//
// Deliberately absent: mssql "varchar"/"char"/"text" — Go strings bind as
// nvarchar there, and under legacy SQL_* collations the column's non-Unicode
// ORDER BY can disagree with the Unicode comparison rules applied after the
// implicit varchar→nvarchar conversion, which is silent-row-loss territory.
// On mssql only the nvarchar/nchar types (Unicode on both sides) qualify;
// see tupleKeysetSafeComponent.
var tupleKeysetTextTypes = map[string]bool{
	"varchar": true, "character varying": true, "char": true, "character": true,
	"bpchar": true, "nvarchar": true, "nchar": true, "text": true,
	"tinytext": true, "mediumtext": true, "longtext": true, "clob": true,
}

// tupleKeysetScalarTypes are non-integer, non-text types that are safe tuple
// components (#629): they order identically on both sides of the comparison
// with no collation involvement, scan as JSON-round-trippable Go values with
// dmt's drivers (uuid/decimal → string or []byte-normalized-to-string), and
// have no ValueConverter registered. Date/time types stay off this list:
// cross-engine timezone, affinity, and driver time.Time binding semantics can
// make ORDER BY and the bound-watermark comparison disagree.
var tupleKeysetScalarTypes = map[string]bool{
	"uuid":    true,
	"decimal": true, "numeric": true, "number": true,
}

// tupleKeysetSafeComponent reports whether one PK column is a safe tuple
// keyset component on the given source engine (#616/#629).
func tupleKeysetSafeComponent(c *Column, srcDBType string) bool {
	// Non-null is required: SQLite permits NULL in PK columns unless
	// declared NOT NULL, and a NULL watermark makes the tuple comparison
	// (a,b) > (NULL,…) evaluate to NULL — matching no rows and silently
	// truncating the transfer.
	if c.IsNullable {
		return false
	}
	dt := strings.ToLower(c.DataType)

	if c.IsIntegerType() {
		// Only unsigned BIGINT is unsafe: it can hold values above
		// math.MaxInt64 that scan as uint64, which database/sql rejects as
		// a bound query parameter — so a tuple watermark there fails the
		// next page. Narrower unsigned integers (INT/SMALLINT/… UNSIGNED,
		// all ≤ 2^32) fit in int64 and stay eligible. MySQL reports
		// DATA_TYPE "bigint" for BIGINT UNSIGNED, with the marker only in
		// FullDataType.
		if (dt == "bigint" || dt == "int8") && strings.Contains(strings.ToLower(c.FullDataType), "unsigned") {
			return false
		}
		return true
	}

	if tupleKeysetTextTypes[dt] {
		// mssql: Go strings bind as nvarchar; only Unicode column types
		// compare under the same (Unicode) rules their ORDER BY uses.
		// varchar/char under legacy SQL_* collations can sort differently
		// non-Unicode vs Unicode, so they stay on ROW_NUMBER.
		if strings.EqualFold(srcDBType, "mssql") {
			return dt == "nvarchar" || dt == "nchar"
		}
		return true
	}

	return tupleKeysetScalarTypes[dt]
}

// TupleKeysetEligible reports whether this table's transfer should page via
// tuple keyset — WHERE (a,…) > (?,…) ORDER BY a,… — instead of the slow
// single-reader ROW_NUMBER fallback (#616/#629). It covers safe PK components
// for both multi-column keys and single-column keys that are not already owned
// by the legacy parallel range-split keyset path (SupportsKeysetPagination).
func (t *Table) TupleKeysetEligible(srcDBType string) bool {
	if len(t.PKColumns) == 0 {
		return false
	}
	if t.SupportsKeysetPagination() {
		return false // parallel integer path owns single-column integer PKs
	}
	for i := range t.PKColumns {
		if !tupleKeysetSafeComponent(&t.PKColumns[i], srcDBType) {
			return false
		}
	}
	return true
}

// TupleKeysetRoutable is THE routing predicate for the tuple keyset path,
// shared by transfer.Execute (strategy selection) and the orchestrator's
// JobBuilder (partitioning): a table routes to tuple keyset only when it is
// eligible AND the source engine's primary keys are unique
// (SupportsCompositeKeyset — ClickHouse sorting keys are not). Using one
// function in both places guarantees a tuple-paged table is never given
// StartRow/EndRow ROW_NUMBER partitions the tuple reader cannot interpret.
func TupleKeysetRoutable(t *Table, srcDBType string) bool {
	if !t.TupleKeysetEligible(srcDBType) {
		return false
	}
	d := GetDialect(srcDBType)
	return d != nil && d.SupportsCompositeKeyset()
}

// GetPKColumn returns the PK column metadata if single-column PK.
func (t *Table) GetPKColumn() *Column {
	if len(t.PKColumns) == 1 {
		return &t.PKColumns[0]
	}
	return nil
}

// GetName returns the table name (implements target.TableInfo interface).
func (t *Table) GetName() string {
	return t.Name
}

// GetColumnNames returns a slice of column names (implements target.TableInfo interface).
func (t *Table) GetColumnNames() []string {
	names := make([]string, len(t.Columns))
	for i, col := range t.Columns {
		names[i] = col.Name
	}
	return names
}

// Column represents a table column.
// DecimalShape is a DECIMAL(Precision, Scale) declaration.
type DecimalShape struct {
	Precision int
	Scale     int
}

type Column struct {
	Name         string `json:"name"`
	DataType     string `json:"data_type"`
	FullDataType string `json:"full_data_type,omitempty"`
	MaxLength    int    `json:"max_length"`
	Precision    int    `json:"precision"`
	Scale        int    `json:"scale"`
	IsNullable   bool   `json:"is_nullable"`
	IsIdentity   bool   `json:"is_identity"`
	DefaultValue string `json:"default_value,omitempty"`
	OrdinalPos   int    `json:"ordinal_position"`
	SRID         int    `json:"srid,omitempty"` // Spatial Reference ID for geography/geometry columns (0 = default/unset)
	// DatetimePrecision is the declared fractional-seconds precision of a
	// temporal column (SQL Server datetime2(7) → 7), nil when the reader
	// does not report it. It reaches SMT so the target keeps the precision
	// and warns when it must clamp (#768).
	DatetimePrecision *int `json:"datetime_precision,omitempty"`
	// FittedDecimal is the DECIMAL(p,s) shape sized from the source data for
	// an unconstrained decimal column on a target with no unconstrained
	// decimal type (#771). It is set just before tables are created and only
	// steers DDL, so it is never serialized.
	FittedDecimal *DecimalShape `json:"-"`
	SampleValues  []string      `json:"sample_values,omitempty"` // Sample data values for AI type mapping context
}

// IsIntegerType returns true if the column is an integer type.
func (c *Column) IsIntegerType() bool {
	switch strings.ToLower(c.DataType) {
	case "int", "integer", "bigint", "smallint", "tinyint", "mediumint",
		"int2", "int4", "int8", "serial", "bigserial", "smallserial":
		return true
	}
	return false
}

// GoValueBytes returns the estimated heap cost of the Go value stored inside
// the interface{} for this column type. This does NOT include the 16-byte
// interface header — that is accounted for in GoHeapBytesPerRow as part of
// the []any slice layout. All sizes derive from Go's type system and the
// column's declared MaxLength.
func (c *Column) GoValueBytes() int64 {
	dt := strings.ToLower(c.DataType)

	// sizeof constants derived from Go's type system (not magic numbers)
	const (
		sizeofStringHeader = int64(unsafe.Sizeof(""))          // 16: pointer + length
		sizeofSliceHeader  = int64(unsafe.Sizeof([]byte{}))    // 24: pointer + length + cap
		sizeofTimeStruct   = int64(unsafe.Sizeof(time.Time{})) // time.Time: wall + ext + loc
		sizeofScalar       = 8                                 // int64, float64, etc.
	)

	//nolint:staticcheck // predicate form keeps related type aliases grouped by storage family.
	switch {
	// Fixed-size integer types → int64 (8 bytes)
	case dt == "int" || dt == "integer" || dt == "bigint" || dt == "smallint" ||
		dt == "tinyint" || dt == "int2" || dt == "int4" || dt == "int8" ||
		dt == "serial" || dt == "bigserial" || dt == "smallserial" ||
		dt == "mediumint":
		return sizeofScalar

	// Fixed-size float types → float64 (8 bytes)
	case dt == "float" || dt == "real" || dt == "double" || dt == "float4" ||
		dt == "float8" || dt == "double precision" || dt == "money" ||
		dt == "smallmoney":
		return sizeofScalar

	// Boolean → bool (aligned to word boundary)
	case dt == "bit" || dt == "bool" || dt == "boolean":
		return sizeofScalar

	// Decimal/numeric → Go string from database/sql
	case dt == "decimal" || dt == "numeric" || dt == "number":
		digits := int64(c.Precision) + 2 // precision + sign + decimal point
		if digits < 20 {
			digits = 20
		}
		return sizeofStringHeader + digits

	// Time types → time.Time struct
	case dt == "date" || dt == "time" || dt == "datetime" || dt == "datetime2" ||
		dt == "datetimeoffset" || dt == "smalldatetime" || dt == "timestamp" ||
		dt == "timestamptz" || dt == "timestamp without time zone" ||
		dt == "timestamp with time zone" || dt == "timetz":
		return sizeofTimeStruct

	// UUID → string "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
	case dt == "uniqueidentifier" || dt == "uuid":
		return sizeofStringHeader + 36

	// Large binary types → []byte header + larger estimate for unbounded content
	case dt == "image" || dt == "bytea" || dt == "blob" ||
		dt == "mediumblob" || dt == "longblob":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // 4KB: realistic average for binary content columns
		}
		return sizeofSliceHeader + dataLen

	// Binary types → []byte header + data.
	// Unbounded varbinary(MAX) can hold large content like image/blob types,
	// so it uses the same 4KB estimate to match the large binary branch above.
	case dt == "varbinary" || dt == "binary" || dt == "tinyblob":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // unbounded varbinary(MAX): same as IMAGE/BLOB estimate
		}
		return sizeofSliceHeader + dataLen

	// Unbounded text types → string header + larger estimate for TEXT/NTEXT content.
	// These types commonly hold large content (HTML, JSON documents, etc.) so
	// the estimate must be high enough to prevent pipeline buffer undersizing
	// that causes memory ballooning.
	case dt == "text" || dt == "ntext" || dt == "mediumtext" || dt == "longtext" ||
		dt == "json" || dt == "jsonb" || dt == "xml":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // 4KB: realistic average for text/JSON/XML content columns
		}
		return sizeofStringHeader + dataLen

	// String types → string header + character data.
	// Unbounded types (MAX/-1) like nvarchar(MAX) commonly hold large content
	// identical to TEXT/NTEXT, so they use the same 4KB estimate to avoid
	// underestimating row bytes, which makes bytes-per-chunk look smaller,
	// allows too many buffered chunks, and can balloon memory usage.
	case dt == "varchar" || dt == "nvarchar" || dt == "char" || dt == "nchar" ||
		dt == "tinytext" ||
		dt == "character varying" || dt == "character":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // unbounded varchar(MAX): same as TEXT/NTEXT estimate
		}
		return sizeofStringHeader + dataLen

	// Spatial types → string serialization
	case dt == "geography" || dt == "geometry":
		return sizeofStringHeader + 512

	default:
		return sizeofScalar
	}
}

// GoHeapBytesPerRow returns the estimated Go heap cost for one row of this table
// stored as []any. The layout is:
//
//	[]any slice header (24 bytes)
//	+ N interface{} slots (N × 16 bytes: type pointer + data pointer each)
//	+ N heap-allocated values (varies by column type)
//
// All sizes are derived from Go's type system and column metadata.
func (t *Table) GoHeapBytesPerRow() int64 {
	if len(t.Columns) == 0 {
		return 0
	}

	n := int64(len(t.Columns))

	// []any slice: header + backing array of interface{} values
	sliceHeader := int64(unsafe.Sizeof([]any{}))         // 24 bytes
	ifaceSlots := n * int64(2*unsafe.Sizeof(uintptr(0))) // N × 16 bytes

	// Sum of heap-allocated values pointed to by each interface
	var valueBytes int64
	for i := range t.Columns {
		valueBytes += t.Columns[i].GoValueBytes()
	}

	return sliceHeader + ifaceSlots + valueBytes
}

// IsSpatialType returns true if the column is a spatial type.
func (c *Column) IsSpatialType() bool {
	switch c.DataType {
	case "geography", "geometry":
		return true
	}
	return false
}

// Partition represents a data partition for parallel processing.
type Partition struct {
	TableName        string `json:"table_name"`
	PartitionID      int    `json:"partition_id"`
	MinPK            any    `json:"min_pk"`    // For keyset pagination
	MaxPK            any    `json:"max_pk"`    // For keyset pagination
	StartRow         int64  `json:"start_row"` // For ROW_NUMBER pagination (0-indexed)
	EndRow           int64  `json:"end_row"`   // For ROW_NUMBER pagination (exclusive)
	RowCount         int64  `json:"row_count"`
	IsFirstPartition bool   `json:"is_first_partition"` // True for partition 1; coordinates partition cleanup during retries
}

// Index represents a table index.
type Index struct {
	Name        string   `json:"name"`
	Columns     []string `json:"columns"`
	IsUnique    bool     `json:"is_unique"`
	IsClustered bool     `json:"is_clustered"`
	IncludeCols []string `json:"include_cols"` // Non-key included columns (covering index)
	Filter      string   `json:"filter"`       // Filter expression (filtered index)
}

// ForeignKey represents a foreign key constraint.
type ForeignKey struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefSchema  string   `json:"ref_schema"`
	RefColumns []string `json:"ref_columns"`
	OnDelete   string   `json:"on_delete"` // CASCADE, SET NULL, NO ACTION, etc.
	OnUpdate   string   `json:"on_update"`
}

// CheckConstraint represents a check constraint.
type CheckConstraint struct {
	Name       string `json:"name"`
	Definition string `json:"definition"`
}

// ValidateIdentifier checks if a database identifier (schema, table, column name)
// is safe to use in SQL queries. Returns an error if the identifier contains
// potentially dangerous characters that could enable SQL injection.
//
// Valid identifiers:
// - Start with letter or underscore
// - Contain only letters, digits, underscores, and spaces (spaces allowed for SQL Server)
// - Maximum length of 128 characters (SQL Server limit)
// - Not empty
func ValidateIdentifier(name string) error {
	if name == "" {
		return fmt.Errorf("identifier cannot be empty")
	}

	if len(name) > 128 {
		return fmt.Errorf("identifier too long: %d characters (max 128)", len(name))
	}

	// Check first character: must be letter or underscore
	first := rune(name[0])
	if !isValidIdentifierStart(first) {
		return fmt.Errorf("identifier must start with letter or underscore: %q", name)
	}

	// Check remaining characters
	for i, r := range name {
		if i == 0 {
			continue // Already checked
		}
		if !isValidIdentifierChar(r) {
			return fmt.Errorf("identifier contains invalid character %q at position %d: %q", r, i, name)
		}
	}

	return nil
}

// isValidIdentifierStart returns true if r is a valid first character for an identifier.
func isValidIdentifierStart(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
}

// isValidIdentifierChar returns true if r is valid anywhere in an identifier.
func isValidIdentifierChar(r rune) bool {
	return isValidIdentifierStart(r) ||
		(r >= '0' && r <= '9') ||
		r == ' ' || // SQL Server allows spaces in identifiers
		r == '$' || // PostgreSQL allows $ in identifiers
		r == '#' // SQL Server allows # for temp tables
}

// MustValidateIdentifier validates an identifier and panics if invalid.
// Use only when identifier comes from trusted source (e.g., INFORMATION_SCHEMA).
func MustValidateIdentifier(name string) {
	if err := ValidateIdentifier(name); err != nil {
		panic(fmt.Sprintf("invalid identifier: %v", err))
	}
}
