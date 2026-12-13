package validation

import (
	"math/big"
	"strings"
	"time"

	"github.com/johndauphine/dmt/v5/internal/source"
	"github.com/johndauphine/dmt/v5/internal/typemap"
)

// sampleTimeOfDay is a TIME value as nanoseconds since midnight. go-mssqldb
// scans SQL Server time as a time.Time on 0001-01-01 while pgx returns
// PostgreSQL time as text, so neither form compares across engines (#769).
type sampleTimeOfDay int64

// sqlServerPostgresNormalizer compares SQL Server and PostgreSQL values whose
// drivers scan them differently: decimals and temporal values.
//
// Decimals compare by exact value. PostgreSQL returns an unconstrained
// numeric as written ("1.5") while SQL Server pads it to the column's scale
// ("1.50000000000000000000"), and #771 sizes that scale from the data.
//
// Temporal values compare at the precision the transfer can actually store.
//
// SQL Server keeps 100ns ticks and PostgreSQL keeps microseconds. Going from
// SQL Server to PostgreSQL the transfer truncates the 7th fractional digit, so
// the SQL Server side is truncated the same way before comparing: the policy
// for #768 is to warn at planning time and compare at microseconds. Going the
// other way nothing is lost and values compare exactly.
func sqlServerPostgresNormalizer(src string) sampleNormalizer {
	return func(column source.Column, value any, endpoint string, _ any) any {
		if isDecimalColumn(column, src) {
			return exactDecimal(value)
		}
		if t, ok := value.(time.Time); ok && src == "mssql" && endpoint == "mssql" {
			value = t.Add(-time.Duration(t.Nanosecond() % int(time.Microsecond)))
		}
		if isTimeOfDayColumn(column, src) {
			if tod, ok := timeOfDay(value); ok {
				return tod
			}
		}
		return value
	}
}

// isTimeOfDayColumn reports whether the source column is a time-of-day type
// without a time zone (SQL Server time, PostgreSQL time).
func isTimeOfDayColumn(column source.Column, src string) bool {
	ct := typemap.ToCanonical(typemap.ColumnInfo{
		UDTName: strings.ToLower(column.DataType), DataType: column.FullDataType,
	}, src)
	return ct.Kind == typemap.KindTime && !ct.WithTZ
}

// timeOfDay converts a scanned TIME value to nanoseconds since midnight.
// It accepts a time.Time (the date part is ignored) or PostgreSQL's text
// form, and reports false for anything else so the value compares as-is.
func timeOfDay(value any) (sampleTimeOfDay, bool) {
	var t time.Time
	switch v := value.(type) {
	case time.Time:
		t = v
	case string:
		parsed, err := time.Parse("15:04:05.999999999", v)
		if err != nil {
			return 0, false
		}
		t = parsed
	case []byte:
		return timeOfDay(string(v))
	default:
		return 0, false
	}
	clock := time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute +
		time.Duration(t.Second())*time.Second + time.Duration(t.Nanosecond())
	return sampleTimeOfDay(clock), true
}

// isDecimalColumn reports whether the source column is an exact decimal type.
func isDecimalColumn(column source.Column, src string) bool {
	ct := typemap.ToCanonical(typemap.ColumnInfo{
		UDTName: strings.ToLower(column.DataType), DataType: column.FullDataType,
	}, src)
	return ct.Kind == typemap.KindDecimal
}

// exactDecimal converts a decimal's text to its exact rational value, so
// trailing zeros and a missing leading zero (".5") do not count as a change.
// Anything else compares as-is.
func exactDecimal(value any) any {
	var text string
	switch v := value.(type) {
	case string:
		text = v
	case []byte:
		text = string(v)
	default:
		return value
	}
	if exact, ok := new(big.Rat).SetString(text); ok {
		return sampleDecimal(exact.RatString())
	}
	return value
}
