package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// kind is a probe column's meaning, which decides how its values compare
// across engines. The check is deliberately separate from dmt's own sample
// validation so that a blind spot there cannot hide a loss here.
type kind string

const (
	kindInt         kind = "int"
	kindDecimal     kind = "decimal"
	kindFloat       kind = "float" // double precision
	kindReal        kind = "real"  // single precision: compared as float32
	kindBool        kind = "bool"
	kindText        kind = "text"
	kindBytes       kind = "bytes"
	kindDate        kind = "date"
	kindTime        kind = "time" // time of day, or a MySQL TIME duration
	kindTimestamp   kind = "timestamp"
	kindTimestampTZ kind = "timestamptz" // an instant: compared in UTC
	kindUUID        kind = "uuid"
	kindJSON        kind = "json"
	kindOther       kind = "other" // compared by its text
)

func (k kind) valid() bool {
	switch k {
	case kindInt, kindDecimal, kindFloat, kindReal, kindBool, kindText, kindBytes,
		kindDate, kindTime, kindTimestamp, kindTimestampTZ, kindUUID, kindJSON, kindOther:
		return true
	}
	return false
}

// canonical spells a scanned value so that equal values from any engine
// spell the same. eng is the engine the value was read from (SQL Server
// stores GUIDs mixed-endian). A value that cannot be read as the kind is
// spelled with its Go type, so it never matches a parsed value.
func canonical(v any, k kind, eng string) string {
	if v == nil {
		return "NULL"
	}
	var (
		s  string
		ok bool
	)
	switch k {
	case kindInt:
		s, ok = canonicalInt(v)
	case kindDecimal:
		s, ok = canonicalDecimal(v)
	case kindFloat:
		s, ok = canonicalFloat(v, 64)
	case kindReal:
		s, ok = canonicalFloat(v, 32)
	case kindBool:
		s, ok = canonicalBool(v)
	case kindText:
		s, ok = canonicalText(v)
	case kindBytes:
		s, ok = canonicalBytes(v)
	case kindDate:
		s, ok = canonicalDate(v)
	case kindTime:
		s, ok = canonicalTime(v)
	case kindTimestamp:
		s, ok = canonicalTimestamp(v, false)
	case kindTimestampTZ:
		s, ok = canonicalTimestamp(v, true)
	case kindUUID:
		s, ok = canonicalUUID(v, eng)
	case kindJSON:
		s, ok = canonicalJSON(v)
	default:
		s, ok = canonicalText(v)
		if !ok {
			s, ok = fmt.Sprint(v), true
		}
	}
	if !ok {
		return fmt.Sprintf("unreadable %T(%v)", v, v)
	}
	return s
}

// textOf returns the text of a string, []byte or Stringer value.
func textOf(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	case fmt.Stringer:
		return x.String(), true
	}
	return "", false
}

func canonicalInt(v any) (string, bool) {
	switch x := v.(type) {
	case int64:
		return strconv.FormatInt(x, 10), true
	case int32:
		return strconv.FormatInt(int64(x), 10), true
	case int16:
		return strconv.FormatInt(int64(x), 10), true
	case int8:
		return strconv.FormatInt(int64(x), 10), true
	case int:
		return strconv.Itoa(x), true
	case uint64:
		return strconv.FormatUint(x, 10), true
	case uint32:
		return strconv.FormatUint(uint64(x), 10), true
	case uint16:
		return strconv.FormatUint(uint64(x), 10), true
	case uint8:
		return strconv.FormatUint(uint64(x), 10), true
	case *big.Int:
		return x.String(), true
	}
	if s, ok := textOf(v); ok {
		n, ok := new(big.Int).SetString(strings.TrimSpace(s), 10)
		if ok {
			return n.String(), true
		}
	}
	// A decimal or float holding a whole number is the same integer.
	if s, ok := canonicalDecimal(v); ok {
		if r, _ := new(big.Rat).SetString(s); r != nil && r.IsInt() {
			return r.Num().String(), true
		}
	}
	return "", false
}

// canonicalDecimal spells a number as an exact fraction, so trailing zeros
// do not matter but any change of value does. A float contributes its exact
// binary value: 0.1 stored as a float is not the decimal 0.1.
func canonicalDecimal(v any) (string, bool) {
	r := new(big.Rat)
	switch x := v.(type) {
	case float64:
		if r.SetFloat64(x) == nil {
			return "", false
		}
		return r.RatString(), true
	case float32:
		if r.SetFloat64(float64(x)) == nil {
			return "", false
		}
		return r.RatString(), true
	}
	if s, ok := canonicalInt64ish(v); ok {
		return s, true
	}
	if s, ok := textOf(v); ok {
		if _, ok := r.SetString(strings.TrimSpace(s)); ok {
			return r.RatString(), true
		}
	}
	return "", false
}

// canonicalInt64ish spells Go integer types without the text fallbacks of
// canonicalInt, so canonicalDecimal and canonicalInt cannot recurse.
func canonicalInt64ish(v any) (string, bool) {
	switch v.(type) {
	case int64, int32, int16, int8, int, uint64, uint32, uint16, uint8, *big.Int:
		return canonicalInt(v)
	}
	return "", false
}

// canonicalFloat spells a float at the given precision. Single-precision
// values compare as float32, so a real widened to double still matches.
func canonicalFloat(v any, bits int) (string, bool) {
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case float32:
		f = float64(x)
	default:
		s, ok := textOf(v)
		if !ok {
			if n, ok := canonicalInt64ish(v); ok {
				s = n
			} else {
				return "", false
			}
		}
		parsed, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return "", false
		}
		f = parsed
	}
	if bits == 32 {
		return strconv.FormatFloat(float64(float32(f)), 'g', -1, 32), true
	}
	return strconv.FormatFloat(f, 'g', -1, 64), true
}

func canonicalBool(v any) (string, bool) {
	if b, ok := v.(bool); ok {
		return strconv.FormatBool(b), true
	}
	if n, ok := canonicalInt64ish(v); ok {
		switch n {
		case "0":
			return "false", true
		case "1":
			return "true", true
		}
		return "", false
	}
	if s, ok := textOf(v); ok {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "1", "t", "true":
			return "true", true
		case "0", "f", "false":
			return "false", true
		}
	}
	return "", false
}

func canonicalText(v any) (string, bool) {
	s, ok := textOf(v)
	if !ok {
		return "", false
	}
	return "'" + s + "'", true
}

func canonicalBytes(v any) (string, bool) {
	switch x := v.(type) {
	case []byte:
		return "0x" + hex.EncodeToString(x), true
	case string:
		return "0x" + hex.EncodeToString([]byte(x)), true
	}
	return "", false
}

// Temporal text layouts the engines return when a value is scanned as text.
var (
	dateLayout      = "2006-01-02"
	timestampLayout = "2006-01-02 15:04:05.999999999"
	tzLayouts       = []string{"2006-01-02 15:04:05.999999999Z07:00", "2006-01-02 15:04:05.999999999Z07", "2006-01-02T15:04:05.999999999Z07:00", "2006-01-02 15:04:05.999999999 -07:00"}
)

func canonicalDate(v any) (string, bool) {
	if t, ok := v.(time.Time); ok {
		return t.Format(dateLayout), true
	}
	if s, ok := textOf(v); ok {
		s = strings.TrimSpace(s)
		if len(s) >= 10 {
			if t, err := time.Parse(dateLayout, s[:10]); err == nil {
				return t.Format(dateLayout), true
			}
		}
	}
	return "", false
}

// canonicalTime spells a TIME value as a signed duration, since MySQL TIME
// ranges from -838:59:59 to 838:59:59. A time.Time contributes its clock.
func canonicalTime(v any) (string, bool) {
	var d time.Duration
	switch x := v.(type) {
	case time.Time:
		d = time.Duration(x.Hour())*time.Hour + time.Duration(x.Minute())*time.Minute +
			time.Duration(x.Second())*time.Second + time.Duration(x.Nanosecond())
	case time.Duration:
		d = x
	default:
		s, ok := textOf(v)
		if !ok {
			return "", false
		}
		parsed, ok := parseClock(strings.TrimSpace(s))
		if !ok {
			return "", false
		}
		d = parsed
	}
	return formatClock(d), true
}

// parseClock reads [-]H+:MM:SS[.fraction].
func parseClock(s string) (time.Duration, bool) {
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return 0, false
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	secPart, frac, _ := strings.Cut(parts[2], ".")
	sec, err3 := strconv.Atoi(secPart)
	if err1 != nil || err2 != nil || err3 != nil || len(frac) > 9 {
		return 0, false
	}
	ns := 0
	if frac != "" {
		n, err := strconv.Atoi((frac + "000000000")[:9])
		if err != nil {
			return 0, false
		}
		ns = n
	}
	d := time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(sec)*time.Second + time.Duration(ns)
	if neg {
		d = -d
	}
	return d, true
}

func formatClock(d time.Duration) string {
	sign := ""
	if d < 0 {
		sign, d = "-", -d
	}
	h := d / time.Hour
	m := (d % time.Hour) / time.Minute
	s := (d % time.Minute) / time.Second
	ns := d % time.Second
	out := fmt.Sprintf("%s%02d:%02d:%02d", sign, h, m, s)
	if ns > 0 {
		out += strings.TrimRight(fmt.Sprintf(".%09d", ns), "0")
	}
	return out
}

// canonicalTimestamp spells a timestamp. Without a time zone it compares the
// wall clock as stored; with one it compares the instant in UTC. Text
// without an offset (MySQL TIMESTAMP, read in a UTC session) counts as UTC.
func canonicalTimestamp(v any, instant bool) (string, bool) {
	t, ok := v.(time.Time)
	if !ok {
		s, isText := textOf(v)
		if !isText {
			return "", false
		}
		s = strings.TrimSpace(s)
		var err error
		t, err = time.Parse(timestampLayout, s)
		for _, layout := range tzLayouts {
			if err == nil {
				break
			}
			t, err = time.Parse(layout, s)
		}
		if err != nil {
			return "", false
		}
	}
	if instant {
		return t.UTC().Format(timestampLayout) + "Z", true
	}
	return t.Format(timestampLayout), true
}

// canonicalUUID spells a UUID in lowercase text. SQL Server's 16-byte form
// stores the first three groups little-endian.
func canonicalUUID(v any, eng string) (string, bool) {
	var raw []byte
	switch x := v.(type) {
	case [16]byte:
		raw = x[:]
	case uuid.UUID:
		raw = x[:]
	case []byte:
		if len(x) == 16 {
			raw = append([]byte(nil), x...)
		}
	}
	if raw != nil {
		if eng == "mssql" {
			reverse(raw[0:4])
			reverse(raw[4:6])
			reverse(raw[6:8])
		}
		u, err := uuid.FromBytes(raw)
		if err != nil {
			return "", false
		}
		return u.String(), true
	}
	if s, ok := textOf(v); ok {
		u, err := uuid.Parse(strings.TrimSpace(s))
		if err == nil {
			return u.String(), true
		}
	}
	return "", false
}

func reverse(b []byte) {
	for i, j := 0, len(b)-1; i < j; i, j = i+1, j-1 {
		b[i], b[j] = b[j], b[i]
	}
}

// canonicalJSON re-encodes a JSON document with sorted keys and no spacing.
func canonicalJSON(v any) (string, bool) {
	s, ok := textOf(v)
	if !ok {
		return "", false
	}
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return "", false
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return "", false
	}
	return "json:" + strings.TrimSpace(buf.String()), true
}
