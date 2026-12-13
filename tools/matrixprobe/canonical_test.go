package main

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestCanonicalMatchesAcrossDrivers pins the values different drivers return
// for the same stored value, and values that must not match.
func TestCanonicalMatchesAcrossDrivers(t *testing.T) {
	ist := time.FixedZone("+05:30", 5*3600+1800)
	for _, tc := range []struct {
		name     string
		k        kind
		a, b     any
		engA     string
		engB     string
		wantSame bool
	}{
		{"int widths", kindInt, int16(-32768), int64(-32768), "", "", true},
		{"int text", kindInt, []byte("18446744073709551615"), uint64(18446744073709551615), "", "", true},
		{"int from whole decimal", kindInt, int64(7), []byte("7.0000"), "", "", true},
		{"int changed", kindInt, int64(127), int64(-128), "", "", false},
		{"decimal trailing zeros", kindDecimal, "12.3400", []byte("12.34"), "", "", true},
		{"decimal leading dot", kindDecimal, "-0.0001", []byte("-.0001"), "", "", true},
		{"decimal stored as float", kindDecimal, "12.34", float64(12.34), "", "", false},
		{"decimal changed", kindDecimal, "1.5", "1.50000000000000000001", "", "", false},
		{"double exact", kindFloat, float64(0.1), []byte("0.1"), "", "", true},
		{"double narrowed", kindFloat, float64(0.1), float32(0.1), "", "", false},
		{"real widened", kindReal, float32(0.1), float64(float32(0.1)), "", "", true},
		{"real from text", kindReal, float32(0.1), []byte("0.1"), "", "", true},
		{"real changed", kindReal, float32(0.1), float64(0.2), "", "", false},
		{"bool from bit", kindBool, true, int64(1), "", "", true},
		{"bool from text", kindBool, false, []byte("0"), "", "", true},
		{"bool changed", kindBool, true, int64(0), "", "", false},
		{"text bytes", kindText, "héllo", []byte("héllo"), "", "", true},
		{"text padding matters", kindText, "ab        ", "ab", "", "", false},
		{"empty is not NULL", kindText, "", nil, "", "", false},
		{"bytes", kindBytes, []byte{0, 0xff}, []byte{0, 0xff}, "", "", true},
		{"bytes empty", kindBytes, []byte{}, []byte(nil), "", "", true},
		{"bytes changed", kindBytes, []byte{0x41}, []byte("0x41"), "", "", false},
		{"date", kindDate, time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), []byte("2024-02-29"), "", "", true},
		{"time of day", kindTime, time.Date(1, 1, 1, 12, 34, 56, 500000000, time.UTC), "12:34:56.5", "", "", true},
		{"mysql time over a day", kindTime, []byte("838:59:59.000000"), "838:59:59", "", "", true},
		{"negative time", kindTime, []byte("-12:30:00"), "12:30:00", "", "", false},
		{"time truncated", kindTime, "23:59:59.9999999", "23:59:59.999999", "", "", false},
		{"timestamp wall clock", kindTimestamp, time.Date(2024, 2, 29, 23, 59, 59, 123456000, time.UTC), []byte("2024-02-29 23:59:59.123456"), "", "", true},
		{"timestamp precision", kindTimestamp, time.Date(2024, 2, 29, 23, 59, 59, 123456700, time.UTC), time.Date(2024, 2, 29, 23, 59, 59, 123456000, time.UTC), "", "", false},
		{"instant across zones", kindTimestampTZ, time.Date(2024, 2, 29, 23, 59, 59, 0, ist), time.Date(2024, 2, 29, 18, 29, 59, 0, time.UTC), "", "", true},
		{"instant from naive UTC text", kindTimestampTZ, []byte("1970-01-01 00:00:01"), time.Unix(1, 0), "", "", true},
		{"instant shifted", kindTimestampTZ, time.Date(2024, 2, 29, 23, 59, 59, 0, ist), time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC), "", "", false},
		{"uuid mssql bytes", kindUUID, "6f9619ff-8b86-d011-b42d-00c04fc964ff",
			[]byte{0xff, 0x19, 0x96, 0x6f, 0x86, 0x8b, 0x11, 0xd0, 0xb4, 0x2d, 0x00, 0xc0, 0x4f, 0xc9, 0x64, 0xff}, "postgres", "mssql", true},
		{"uuid clickhouse type", kindUUID, uuid.MustParse("6f9619ff-8b86-d011-b42d-00c04fc964ff"), "6F9619FF-8B86-D011-B42D-00C04FC964FF", "clickhouse", "mssql", true},
		{"uuid bytes read as big-endian", kindUUID, "6f9619ff-8b86-d011-b42d-00c04fc964ff",
			[]byte{0xff, 0x19, 0x96, 0x6f, 0x86, 0x8b, 0x11, 0xd0, 0xb4, 0x2d, 0x00, 0xc0, 0x4f, 0xc9, 0x64, 0xff}, "postgres", "postgres", false},
		{"json key order and spacing", kindJSON, `{"b": 1, "a": [1, 2]}`, []byte(`{"a":[1,2],"b":1}`), "", "", true},
		{"json changed", kindJSON, `{"a": 1}`, `{"a": "1"}`, "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := canonical(tc.a, tc.k, tc.engA), canonical(tc.b, tc.k, tc.engB)
			if (a == b) != tc.wantSame {
				t.Fatalf("canonical %q vs %q: same=%v, want %v", a, b, a == b, tc.wantSame)
			}
		})
	}
}

func TestCanonicalMarksUnreadableValues(t *testing.T) {
	if got := canonical("not a number", kindInt, ""); got != "unreadable string(not a number)" {
		t.Fatalf("got %q", got)
	}
	// An unreadable value never equals a readable one of the same kind.
	if canonical(struct{}{}, kindDate, "") == canonical("2024-01-01", kindDate, "") {
		t.Fatal("unreadable value matched a readable one")
	}
}
