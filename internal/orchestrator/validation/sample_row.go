package validation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/johndauphine/dmt/v5/internal/driver"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/johndauphine/dmt/v5/internal/logging"
	"github.com/johndauphine/dmt/v5/internal/source"
	"github.com/johndauphine/dmt/v5/internal/typemap"
)

// SampleRow (Pass B) picks a deterministic random sample of PK
// values from the source, fetches the full row from BOTH endpoints,
// canonicalizes each column on both sides, and compares row hashes.
// This is dmt's primary "the data really migrated" check: catches
// systematic bugs (column truncation, type coercion, NULL drift,
// value corruption) at a cost bounded by sample size, not table
// size.
//
// Sampling is deterministic across runs: we ORDER BY a hash of the
// PK columns, take the first N. Both sides see the same N PKs (the
// hash is computed by the SQL engine, not driver-side, so we use
// MD5 which is portable across PG/MSSQL/MySQL).
type SampleRow struct {
	// N is the maximum number of rows to sample. Zero means the
	// default (1000).
	N int
	// PercentCap optionally caps the sample at a percentage of the
	// table's row count: effective_n = min(N, rows * PercentCap/100).
	// Zero disables the percent cap. Codex caught the original
	// runner ignoring this knob (#226); the pass now consumes
	// table.RowCount (populated by ExtractSchema) without an extra
	// COUNT round-trip.
	PercentCap float64
}

func (SampleRow) Name() string { return "sample_row" }

func (s SampleRow) Run(ctx context.Context, src, tgt Endpoint, table source.Table) PassResult {
	if !table.HasPK() {
		return PassResult{
			Pass:   "sample_row",
			Status: "skipped",
			Detail: "table has no primary key — sampling without a deterministic key isn't reproducible",
		}
	}

	n := s.N
	if n <= 0 {
		n = 1000
	}
	// Apply percent cap when configured. ExtractSchema populates
	// table.RowCount so we don't need a separate COUNT.
	if s.PercentCap > 0 && table.RowCount > 0 {
		capN := int(float64(table.RowCount) * s.PercentCap / 100.0)
		if capN < n {
			n = capN
		}
		if n < 1 {
			n = 1
		}
	}

	pks, err := samplePKValues(ctx, src, table, n)
	if err != nil {
		return PassResult{
			Pass:           "sample_row",
			Status:         "fail",
			ExecutionError: true,
			Detail:         fmt.Sprintf("source PK sampling failed: %v", err),
		}
	}
	if len(pks) == 0 {
		return PassResult{
			Pass:   "sample_row",
			Status: "ok",
			Detail: "table is empty, nothing to sample",
		}
	}

	cols := allColumnNames(table)
	pkCols := pkColumnNames(table)
	normalize, err := sampleTableNormalizer(ctx, src, tgt, table)
	if err != nil {
		return PassResult{Pass: s.Name(), Status: "fail", ExecutionError: true, Detail: fmt.Sprintf("reading target column types: %v", err)}
	}

	integerKeys, err := postgresIntegerSampleKeys(ctx, src, tgt, table, pkCols)
	if err != nil {
		return PassResult{Pass: s.Name(), Status: "fail", ExecutionError: true, Detail: fmt.Sprintf("reading target key types: %v", err)}
	}

	var missing, mismatched, queryErrors, disappeared int
	var findings []Finding
	for _, pk := range pks {
		srcVals, srcFound, err := fetchRowValues(ctx, src, table, cols, pkCols, pk)
		if err != nil {
			queryErrors++
			findings = append(findings, Finding{
				Pass:     "sample_row",
				Table:    table.Name,
				Severity: "error",
				Detail:   fmt.Sprintf("source fetch for PK %v failed: %v", pk, err),
			})
			continue
		}
		// The target stores the transfer's normalized key values, so look the
		// row up by those rather than by the raw source representation.
		targetKeys := sampleTargetKeyValues(src.normalize(table, pkCols, pk), integerKeys)
		tgtVals, tgtFound, err := fetchRowValues(ctx, tgt, table, cols, pkCols, targetKeys)
		if err != nil {
			queryErrors++
			findings = append(findings, Finding{
				Pass:     "sample_row",
				Table:    table.Name,
				Severity: "error",
				Detail:   fmt.Sprintf("target fetch for PK %v failed: %v", pk, err),
			})
			continue
		}

		// We started from source PKs so srcFound should always be
		// true (unless concurrent activity is deleting under us).
		// tgtFound=false → missing row.
		if !srcFound {
			disappeared++
			continue
		}
		if !tgtFound {
			missing++
			findings = append(findings, Finding{
				Pass:     "sample_row",
				Table:    table.Name,
				Severity: "error",
				Detail:   fmt.Sprintf("PK %v exists in source but not target", pk),
			})
			continue
		}
		srcDigest, srcErr := rowDigest(table, cols, srcVals, tgtVals, normalizeDriver(src.Driver), normalize)
		tgtDigest, tgtErr := rowDigest(table, cols, tgtVals, srcVals, normalizeDriver(tgt.Driver), normalize)
		if err := errors.Join(srcErr, tgtErr); err != nil {
			queryErrors++
			findings = append(findings, Finding{
				Pass:     "sample_row",
				Table:    table.Name,
				Severity: "error",
				Detail:   fmt.Sprintf("hashing PK %v failed: %v", pk, err),
			})
			continue
		}
		if !equalDigests(srcDigest, tgtDigest) {
			mismatched++
			findings = append(findings, Finding{
				Pass:     "sample_row",
				Table:    table.Name,
				Severity: "error",
				Detail: fmt.Sprintf("PK %v row digests differ: src=%s… tgt=%s…",
					pk, hex.EncodeToString(srcDigest)[:16], hex.EncodeToString(tgtDigest)[:16]),
			})
		}
	}

	if len(findings) == 0 && disappeared > 0 {
		return PassResult{Pass: "sample_row", Status: "warn", Detail: fmt.Sprintf("%d sampled source rows disappeared before comparison", disappeared)}
	}
	if len(findings) == 0 {
		return PassResult{
			Pass:   "sample_row",
			Status: "ok",
			Detail: fmt.Sprintf("%d sampled rows; all values match", len(pks)),
		}
	}
	return PassResult{
		Pass:           "sample_row",
		Status:         "fail",
		ExecutionError: queryErrors > 0,
		Detail: fmt.Sprintf("%d sampled rows; %d missing, %d value-mismatch, %d query errors, %d source rows disappeared",
			len(pks), missing, mismatched, queryErrors, disappeared),
		Findings: findings,
	}
}

// samplePKValues pulls N PK tuples in deterministic order from the
// source. ORDER BY MD5(PK) → first N. Same sort key on the target
// side would give the same N PKs, but we don't need that — we use
// the source's sample to drive PK-lookups against the target.
//
// Cross-driver compatible hash: MD5 exists everywhere. The output
// formatting differs per DB but only matters for ORDER BY purposes
// — the actual values driving the sort are the bytes of the digest.
func samplePKValues(ctx context.Context, ep Endpoint, table source.Table, n int) ([][]any, error) {
	if ep.DB == nil {
		return nil, fmt.Errorf("endpoint %s: no DB connection", ep.Driver)
	}
	pkCols := pkColumnNames(table)
	if len(pkCols) == 0 {
		return nil, fmt.Errorf("table has no PK")
	}

	pkSelect := make([]string, len(pkCols))
	for i, c := range pkCols {
		pkSelect[i] = ep.quoteCol(c)
	}

	// MD5 of CONCAT(pk cols cast to text) is portable enough.
	// PG: md5(col1::text || ...).
	// MSSQL: HASHBYTES('MD5', CONVERT(...) + CONVERT(...)).
	// MySQL: MD5(CONCAT_WS('|', col1, col2, ...)).
	// We build the dialect-specific hash expression here and feed
	// it into the ORDER BY. The exact algorithm doesn't matter —
	// only that it produces a deterministic order so the same N
	// rows surface every run.
	hashExpr := samplingOrderExpr(ep, pkCols)
	limitClause := samplingLimitClause(ep.Driver, n)

	var query string
	switch normalizeDriver(ep.Driver) {
	case "mssql":
		// TOP goes BEFORE the column list in MSSQL.
		query = fmt.Sprintf("SELECT TOP %d %s FROM %s ORDER BY %s",
			n, strings.Join(pkSelect, ", "),
			ep.qualifyTable(table.Name), hashExpr)
	default:
		query = fmt.Sprintf("SELECT %s FROM %s ORDER BY %s %s",
			strings.Join(pkSelect, ", "),
			ep.qualifyTable(table.Name),
			hashExpr, limitClause)
	}

	logging.Debug("validation.sample_row: PK sample query: %s", query)

	rows, err := ep.DB.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	var out [][]any
	for rows.Next() {
		vals := make([]any, len(pkCols))
		ptrs := make([]any, len(pkCols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, vals)
	}
	return out, rows.Err()
}

// PostgreSQL infers a lookup parameter's type from the actual target key.
// MySQL TINYINT(1) may map to BOOLEAN or land in an existing integer key.
func postgresIntegerSampleKeys(ctx context.Context, src, tgt Endpoint, table source.Table, pkCols []string) ([]int, error) {
	if normalizeDriver(src.Driver) != "mysql" || normalizeDriver(tgt.Driver) != "postgres" {
		return nil, nil
	}
	var candidates []int
	for i, name := range pkCols {
		for _, col := range table.Columns {
			if col.Name == name && driver.ValueConversionType("mysql", col) == "tinyint(1)" {
				candidates = append(candidates, i)
				break
			}
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	if tgt.DB == nil {
		return nil, fmt.Errorf("no PostgreSQL target connection")
	}
	selected := make([]string, len(candidates))
	for i, index := range candidates {
		selected[i] = tgt.quoteCol(pkCols[index])
	}
	rows, err := tgt.DB.QueryContext(ctx, fmt.Sprintf("SELECT %s FROM %s LIMIT 0",
		strings.Join(selected, ", "), tgt.qualifyTable(table.Name)))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	var integerKeys []int
	for i, typ := range types {
		switch strings.ToLower(typ.DatabaseTypeName()) {
		case "int2", "int4", "int8", "smallint", "integer", "bigint":
			integerKeys = append(integerKeys, candidates[i])
		}
	}
	return integerKeys, nil
}

func sampleTargetKeyValues(keys []any, integerKeys []int) []any {
	if len(integerKeys) == 0 {
		return keys
	}
	out := slices.Clone(keys)
	for _, index := range integerKeys {
		if flag, ok := keys[index].(bool); ok {
			out[index] = int64(0)
			if flag {
				out[index] = int64(1)
			}
		}
	}
	return out
}

// fetchRowValues pulls one row by PK from the endpoint, with the
// endpoint's transfer value converters applied (or found=false if no
// row matches). Used by both source and target sides of the
// sample-row comparison.
func fetchRowValues(ctx context.Context, ep Endpoint, table source.Table,
	cols, pkCols []string, pkValues []any) (vals []any, found bool, err error) {
	if ep.DB == nil {
		return nil, false, fmt.Errorf("no DB connection")
	}

	selectList := make([]string, len(cols))
	for i, c := range cols {
		selectList[i] = ep.quoteCol(c)
	}

	// Build WHERE pk1 = ? AND pk2 = ? with the right placeholder
	// style per driver. Use sql.Named for MSSQL to dodge the
	// `?`-vs-`@p1` placeholder mismatch (Codex caught the same
	// trap on #166).
	driver := normalizeDriver(ep.Driver)
	whereClauses := make([]string, len(pkCols))
	args := make([]any, len(pkCols))
	for i, c := range pkCols {
		quoted := ep.quoteCol(c)
		switch driver {
		case "postgres":
			whereClauses[i] = fmt.Sprintf("%s = $%d", quoted, i+1)
			args[i] = pkValues[i]
		case "mssql":
			whereClauses[i] = fmt.Sprintf("%s = @p%d", quoted, i+1)
			args[i] = sql.Named(fmt.Sprintf("p%d", i+1), pkValues[i])
		default: // mysql + fallback use ?
			whereClauses[i] = fmt.Sprintf("%s = ?", quoted)
			args[i] = pkValues[i]
		}
	}

	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s",
		strings.Join(selectList, ", "),
		ep.qualifyTable(table.Name),
		strings.Join(whereClauses, " AND "))

	row := ep.DB.QueryRowContext(ctx, query, args...)
	scanVals := make([]any, len(cols))
	scanPtrs := make([]any, len(cols))
	for i := range scanVals {
		scanPtrs[i] = &scanVals[i]
	}
	if err := row.Scan(scanPtrs...); err != nil {
		if err == sql.ErrNoRows {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("scan: %w", err)
	}
	return ep.normalize(table, cols, scanVals), true, nil
}

// rowDigest returns the SHA-256 of one endpoint's canonicalized row. peers
// holds the other endpoint's values for the same columns, so a normalizer can
// pick a representation both sides share.
func rowDigest(table source.Table, cols []string, vals, peers []any, endpoint string, normalize sampleNormalizer) ([]byte, error) {
	h := sha256.New()
	enc := CanonicalEncoder{}
	for i := range cols {
		value := vals[i]
		if normalize != nil {
			value = normalize(table.Columns[i], value, endpoint, peers[i])
		}
		if err := enc.WriteValue(h, value); err != nil {
			return nil, fmt.Errorf("canonicalize column %s: %w", cols[i], err)
		}
	}
	return h.Sum(nil), nil
}

// sampleNormalizer maps one endpoint's scanned value to its comparison form.
// peer is the other endpoint's value for the same column and row.
type sampleNormalizer func(column source.Column, value any, endpoint string, peer any) any

func sampleTableNormalizer(ctx context.Context, src, tgt Endpoint, table source.Table) (sampleNormalizer, error) {
	sourceDriver, targetDriver := normalizeDriver(src.Driver), normalizeDriver(tgt.Driver)
	normalize := withSQLServerGUIDText(targetDriver, sampleValueNormalizer(sourceDriver, targetDriver))
	if sourceDriver != "mysql" || targetDriver != "clickhouse" {
		return normalize, nil
	}
	widths, err := clickHouseCharWidths(ctx, tgt, table)
	if err != nil || len(widths) == 0 {
		return normalize, err
	}
	return func(col source.Column, value any, endpoint string, peer any) any {
		width := widths[col.Name]
		if width == 0 {
			return normalize(col, value, endpoint, peer)
		}
		var data []byte
		switch v := value.(type) {
		case string:
			data = []byte(v)
		case []byte:
			data = v
		default:
			return value
		}
		if endpoint == "mysql" && len(data) < width {
			data = append(bytes.Clone(data), make([]byte, width-len(data))...)
		}
		return data
	}, nil
}

func clickHouseCharWidths(ctx context.Context, tgt Endpoint, table source.Table) (map[string]int, error) {
	chars := make(map[string]string)
	for _, col := range table.Columns {
		if strings.EqualFold(col.DataType, "char") {
			chars[tgt.resolve(col.Name)] = col.Name
		}
	}
	if len(chars) == 0 {
		return nil, nil
	}
	if tgt.DB == nil {
		return nil, fmt.Errorf("no ClickHouse target connection")
	}
	rows, err := tgt.DB.QueryContext(ctx, "SELECT name, type FROM system.columns WHERE database = if(? = '', currentDatabase(), ?) AND table = ?",
		tgt.Schema, tgt.Schema, tgt.resolve(table.Name))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	widths := make(map[string]int)
	for rows.Next() {
		var name, decl string
		if err := rows.Scan(&name, &decl); err != nil {
			return nil, err
		}
		if sourceName, ok := chars[name]; ok {
			ct := typemap.ToCanonical(typemap.ColumnInfo{UDTName: decl}, "clickhouse")
			if ct.Kind == typemap.KindChar && ct.Length != nil {
				widths[sourceName] = *ct.Length
			}
		}
	}
	return widths, rows.Err()
}

// withSQLServerGUIDText makes a SQL Server target's uniqueidentifier, which
// the driver scans as 16 mixed-endian bytes, compare as the UUID text the
// transfer reads from the source (#767). Only 16-byte values in UUID-typed
// columns are touched; text and NULL pass through to next.
func withSQLServerGUIDText(targetDriver string, next sampleNormalizer) sampleNormalizer {
	if targetDriver != "mssql" {
		return next
	}
	formatGUID := driver.DefaultValueConverters([]string{"uniqueidentifier"})[0]
	return func(column source.Column, value any, endpoint string, peer any) any {
		if raw, ok := value.([]byte); ok && endpoint == "mssql" && len(raw) == 16 {
			switch strings.ToLower(column.DataType) {
			case "uuid", "uniqueidentifier":
				value = formatGUID(raw)
			}
		}
		if next == nil {
			return value
		}
		return next(column, value, endpoint, peer)
	}
}

// sampleValueNormalizer compares mapped values whose drivers scan them
// differently. It is limited to known engine pairs and column types rather
// than treating equal-looking values of unrelated types as equivalent.
func sampleValueNormalizer(src, tgt string) sampleNormalizer {
	switch {
	case src == "mssql" && tgt == "postgres", src == "postgres" && tgt == "mssql":
		return sqlServerPostgresTemporalNormalizer(src)
	case src == "postgres" && tgt == "sqlite":
		return func(column source.Column, value any, endpoint string, peer any) any {
			return normalizePostgresSQLiteValue(column.DataType, value, endpoint == "sqlite", peer)
		}
	case src == "mysql" && tgt == "postgres":
		return func(column source.Column, value any, endpoint string, _ any) any {
			if endpoint == "postgres" && driver.ValueConversionType(src, column) == "tinyint(1)" {
				if n, ok := value.(int64); ok && (n == 0 || n == 1) {
					return n == 1
				}
			}
			return value
		}
	case src == "postgres" && tgt == "mysql":
		return func(column source.Column, value any, endpoint string, _ any) any {
			if endpoint == "mysql" && (column.DataType == "boolean" || column.DataType == "bool") {
				if n, ok := value.(int64); ok && (n == 0 || n == 1) {
					return n == 1
				}
			}
			return value
		}
	case src == "clickhouse" && (tgt == "postgres" || tgt == "mysql"),
		tgt == "clickhouse" && (src == "postgres" || src == "mysql"):
		return func(column source.Column, value any, endpoint string, _ any) any {
			columnType := typemap.ToCanonical(typemap.ColumnInfo{
				UDTName: column.DataType, DataType: column.FullDataType,
			}, src)
			if columnType.Kind == typemap.KindBoolean && endpoint == "mysql" {
				if n, ok := value.(int64); ok && (n == 0 || n == 1) {
					return n == 1
				}
			}
			if columnType.Kind != typemap.KindDecimal {
				return value
			}
			var decimal string
			switch v := value.(type) {
			case string:
				decimal = v
			case []byte:
				decimal = string(v)
			case fmt.Stringer:
				// clickhouse-go scans Decimal as an exact decimal object.
				if endpoint != "clickhouse" {
					return value
				}
				decimal = v.String()
			default:
				return value
			}
			if exact, ok := new(big.Rat).SetString(decimal); ok {
				return sampleDecimal(exact.RatString())
			}
			return value
		}
	default:
		return nil
	}
}

type sampleDecimal string

// normalizePostgresSQLiteValue gives mapped booleans and decimals a common
// representation. SQLite reads NUMERIC affinity as INTEGER or REAL. Compare
// decimal text exactly against the stored integer or float, without rounding
// the PostgreSQL value. See sqliteRealDecimal for how a REAL is spelled.
//
// A column SQLite stores as TEXT (an existing table an upsert loads into)
// keeps the decimal's text, so both sides compare as exact strings: 12.3400
// matches only 12.3400, never 12.34 or the rational spelling 617/50 (#750).
func normalizePostgresSQLiteValue(dataType string, value any, sqlite bool, peer any) any {
	switch strings.ToLower(dataType) {
	case "bool", "boolean":
		if integer, ok := value.(int64); ok && (integer == 0 || integer == 1) {
			return integer == 1
		}
	case "numeric", "decimal":
		var decimal string
		switch v := value.(type) {
		case string:
			decimal = v
		case []byte:
			if sqlite {
				// A BLOB is not a decimal, whatever its bytes spell.
				return value
			}
			decimal = string(v)
		case int64:
			decimal = strconv.FormatInt(v, 10)
		case float64:
			decimal = sqliteRealDecimal(v)
		default:
			return value
		}
		// The text side is the SQLite value, or its PostgreSQL peer.
		textSide := value
		if !sqlite {
			textSide = peer
		}
		if _, ok := textSide.(string); ok {
			return decimal
		}
		if exact, ok := new(big.Rat).SetString(decimal); ok {
			return sampleDecimal(exact.RatString())
		}
	}
	return value
}

// sqliteRealDecimal spells a SQLite REAL as the decimal it stands for.
// Integral floats use their exact binary value: the shortest round-trip
// spelling of 2^63 is 9223372036854776000, which would accept a source that
// lost 192 units and reject the exact 9223372036854775808 (#749). Fractional
// floats keep the shortest spelling so 12.34 still matches its REAL.
func sqliteRealDecimal(v float64) string {
	if !math.IsInf(v, 0) && !math.IsNaN(v) && v == math.Trunc(v) {
		exact, _ := new(big.Float).SetFloat64(v).Int(nil)
		return exact.String()
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// normalize applies the endpoint's transfer value converters to vals, which
// hold the named columns of table in order. It returns vals unchanged when
// the endpoint has no converters, and never mutates the caller's slice.
func (ep Endpoint) normalize(table source.Table, cols []string, vals []any) []any {
	if ep.ValueConverters == nil {
		return vals
	}
	convs := ep.ValueConverters(table, cols)
	out := make([]any, len(vals))
	for i, v := range vals {
		if i < len(convs) && convs[i] != nil {
			v = convs[i](v)
		}
		out[i] = v
	}
	return out
}

func equalDigests(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// samplingOrderExpr returns a driver-specific hash-of-PK expression
// to use in ORDER BY for deterministic sampling. The hash output
// doesn't need to be cryptographically strong; it just needs to
// give a stable, pseudo-random order. Uses the endpoint's
// identifier transform so column names match the target's actual
// casing (PG sanitizes to lowercase).
func samplingOrderExpr(ep Endpoint, pkCols []string) string {
	switch normalizeDriver(ep.Driver) {
	case "postgres":
		parts := make([]string, len(pkCols))
		for i, c := range pkCols {
			parts[i] = fmt.Sprintf("COALESCE(%s::text, '')", ep.quoteCol(c))
		}
		return fmt.Sprintf("md5(%s)", strings.Join(parts, " || '|' || "))
	case "mssql":
		parts := make([]string, len(pkCols))
		for i, c := range pkCols {
			parts[i] = fmt.Sprintf("ISNULL(CONVERT(NVARCHAR(MAX), %s), N'')", ep.quoteCol(c))
		}
		return fmt.Sprintf("HASHBYTES('MD5', %s)", strings.Join(parts, " + N'|' + "))
	case "mysql":
		parts := make([]string, len(pkCols))
		for i, c := range pkCols {
			parts[i] = ep.quoteCol(c)
		}
		return fmt.Sprintf("MD5(CONCAT_WS('|', %s))", strings.Join(parts, ", "))
	default:
		// Fall back to lexicographic PK order — not random, but
		// stable. The sampling still produces a comparable subset.
		quoted := make([]string, len(pkCols))
		for i, c := range pkCols {
			quoted[i] = ep.quoteCol(c)
		}
		return strings.Join(quoted, ", ")
	}
}

// samplingLimitClause returns the right LIMIT-style clause for the
// driver. MSSQL uses TOP (handled inline in the caller).
func samplingLimitClause(driver string, n int) string {
	switch normalizeDriver(driver) {
	case "mssql":
		return ""
	default:
		return fmt.Sprintf("LIMIT %d", n)
	}
}

func normalizeDriver(d string) string {
	switch d {
	case "postgres", "postgresql", "pg":
		return "postgres"
	case "mssql", "sqlserver", "sql-server":
		return "mssql"
	case "mysql", "mariadb", "maria":
		return "mysql"
	default:
		return d
	}
}
