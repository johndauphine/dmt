package validation

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/johndauphine/dmt/v5/internal/source"
)

// TestSQLServerPostgresSampling pins #769 and the #768 policy: TIME
// values compare by time of day across go-mssqldb's time.Time and pgx's text,
// and SQL Server values going to PostgreSQL compare at microseconds because
// that is what the transfer stores. Decimals compare by exact value (#771).
// Changed values must still fail.
func TestSQLServerPostgresSampling(t *testing.T) {
	clock := func(h, m, s, ns int) time.Time { return time.Date(1, 1, 1, h, m, s, ns, time.UTC) }
	ist := time.FixedZone("+05:30", 5*3600+1800)
	for _, tc := range []struct {
		name, src, tgt, typ string
		from, to            any
		match               bool
	}{
		// SQL Server → PostgreSQL
		{"midnight", "mssql", "postgres", "time", clock(0, 0, 0, 0), "00:00:00", true},
		{"half second", "mssql", "postgres", "time", clock(12, 34, 56, 500000000), "12:34:56.5", true},
		{"7th digit truncated", "mssql", "postgres", "time", clock(23, 59, 59, 999999900), "23:59:59.999999", true},
		{"changed time", "mssql", "postgres", "time", clock(12, 34, 56, 0), "12:34:57", false},
		{"rounded instead of truncated", "mssql", "postgres", "time", clock(23, 59, 59, 999999900), "24:00:00", false},
		{"datetime2 7th digit", "mssql", "postgres", "datetime2",
			time.Date(2024, 2, 29, 23, 59, 59, 123456700, time.UTC), time.Date(2024, 2, 29, 23, 59, 59, 123456000, time.UTC), true},
		{"datetime2 changed microsecond", "mssql", "postgres", "datetime2",
			time.Date(2024, 2, 29, 23, 59, 59, 123456700, time.UTC), time.Date(2024, 2, 29, 23, 59, 59, 123457000, time.UTC), false},
		{"datetimeoffset instant", "mssql", "postgres", "datetimeoffset",
			time.Date(2024, 2, 29, 23, 59, 59, 123456700, ist), time.Date(2024, 2, 29, 18, 29, 59, 123456000, time.UTC), true},
		// PostgreSQL → SQL Server: nothing is lost, so values compare exactly.
		{"reverse time", "postgres", "mssql", "time without time zone", "12:34:56.5", clock(12, 34, 56, 500000000), true},
		{"reverse time short name", "postgres", "mssql", "time", "23:59:59.999999", clock(23, 59, 59, 999999000), true},
		{"reverse changed time", "postgres", "mssql", "time", "23:59:59.999999", clock(23, 59, 59, 999999100), false},
		{"reverse timestamp exact", "postgres", "mssql", "timestamp without time zone",
			time.Date(2024, 2, 29, 23, 59, 59, 123456000, time.UTC), time.Date(2024, 2, 29, 23, 59, 59, 123456100, time.UTC), false},
		{"time with time zone untouched", "postgres", "mssql", "time with time zone", "12:34:56+00", clock(12, 34, 56, 0), false},
		// Decimals compare by exact value (#771): SQL Server pads to the scale.
		{"numeric padded to scale", "postgres", "mssql", "numeric", "1.5", []byte("1.50000000000000000000"), true},
		{"numeric without leading zero", "postgres", "mssql", "numeric", "-0.00000000000000000001", []byte("-.00000000000000000001"), true},
		{"numeric integer part", "postgres", "mssql", "numeric", "123456789012345678901234567", []byte("123456789012345678901234567.00000000000"), true},
		{"numeric changed in last digit", "postgres", "mssql", "numeric", "1.5", []byte("1.50000000000000000001"), false},
		{"numeric sign lost", "postgres", "mssql", "numeric", "-7", []byte("7.00000000000"), false},
		{"decimal reverse", "mssql", "postgres", "decimal", []byte("12.30"), "12.3", true},
		{"decimal reverse changed", "mssql", "postgres", "decimal", []byte("12.30"), "12.31", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			normalize := sampleValueNormalizer(tc.src, tc.tgt)
			digest := func(value any, endpoint string, peer any) []byte {
				value = normalize(source.Column{DataType: tc.typ}, value, endpoint, peer)
				h := sha256.New()
				if err := (CanonicalEncoder{}).WriteValue(h, value); err != nil {
					t.Fatal(err)
				}
				return h.Sum(nil)
			}
			if got := bytes.Equal(digest(tc.from, tc.src, tc.to), digest(tc.to, tc.tgt, tc.from)); got != tc.match {
				t.Fatalf("digests match = %v, want %v", got, tc.match)
			}
		})
	}
}

func TestTimeOfDayDoesNotCollideWithOtherValues(t *testing.T) {
	digest := func(value any) []byte {
		h := sha256.New()
		if err := (CanonicalEncoder{}).WriteValue(h, value); err != nil {
			t.Fatal(err)
		}
		return h.Sum(nil)
	}
	if bytes.Equal(digest(sampleTimeOfDay(5)), digest(int64(5))) || bytes.Equal(digest(sampleTimeOfDay(5)), digest("5")) {
		t.Fatal("time-of-day encoding collides with an integer or string")
	}
}
