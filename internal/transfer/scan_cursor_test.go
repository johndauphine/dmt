package transfer

import (
	"database/sql"
	"testing"

	_ "modernc.org/sqlite"
)

func TestScanKeepsSourceCursorBeforeConversion(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT 0 UNION ALL SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cursor := make([]any, 1)
	chunk, _, err := scanRowsWithCursor(rows, 1, []func(any) any{func(v any) any { return v == int64(1) }}, []int{0}, []int{0}, cursor)
	if err != nil || len(chunk) != 2 || chunk[1][0] != true || cursor[0] != int64(1) {
		t.Fatalf("rows=%v cursor=%v err=%v", chunk, cursor, err)
	}
	if mysqlBooleanCursor(false) != int64(0) || mysqlBooleanCursor(float64(1)) != int64(1) {
		t.Fatal("legacy checkpoints must resume in the numeric key space")
	}
}

func TestScanKeepsExactTupleBeforeConversion(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT CAST('a' AS BLOB), CAST('9007199254740993.1250' AS BLOB)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cursor := make([]any, 2)
	convert := func(v any) any { return string(v.([]byte)) }
	chunk, _, err := scanRowsWithCursor(rows, 2, []func(any) any{convert, convert}, []int{0, 1}, []int{0, 1}, cursor)
	if err != nil || len(chunk) != 1 {
		t.Fatalf("scan: %v, err=%v", chunk, err)
	}
	for i, want := range []string{"a", "9007199254740993.1250"} {
		if chunk[0][i] != want || normalizeTupleValue(cursor[i], "mysql") != want {
			t.Fatalf("column %d: payload=%v cursor=%v", i, chunk[0][i], cursor[i])
		}
	}
}
