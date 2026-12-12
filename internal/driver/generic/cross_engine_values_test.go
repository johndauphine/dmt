package generic

import (
	"github.com/johndauphine/dmt/v5/internal/driver"
	"reflect"
	"testing"
)

func TestMySQLToPostgresPreservesEmptyBinary(t *testing.T) {
	catalog, err := LoadCatalog("mysql")
	if err != nil {
		t.Fatal(err)
	}
	conv := (&Dialect{cat: catalog}).ValueConverters([]string{"varbinary"}, "postgres")[0]
	for _, tc := range []struct{ value, want any }{
		{nil, nil},
		{[]byte(nil), []byte{}},
		{[]byte{}, []byte{}},
		{[]byte{0, 65}, []byte{0, 65}},
	} {
		if got := conv(tc.value); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("convert %T(%v) = %T(%v), want %T(%v)", tc.value, tc.value, got, got, tc.want, tc.want)
		}
	}
}

func TestMySQLCrossEngineWriteValues(t *testing.T) {
	catalog, err := LoadCatalog("mysql")
	if err != nil {
		t.Fatal(err)
	}
	d := &Dialect{cat: catalog}
	boolean := driver.ValueConversionType("mysql", driver.Column{DataType: "tinyint", FullDataType: "tinyint(1) unsigned"})
	integer := driver.ValueConversionType("mysql", driver.Column{DataType: "tinyint", FullDataType: "tinyint(4)"})
	pg := d.ValueConverters([]string{boolean, integer}, "postgres")
	if pg[1] != nil || pg[0](int64(1)) != true || pg[0](int64(0)) != false || pg[0](int64(2)) != int64(2) {
		t.Fatal("only valid MySQL boolean values should convert")
	}
	ch := d.ValueConverters([]string{"decimal", "varchar"}, "clickhouse")
	for i, want := range []string{"9007199254740993.1250", "same"} {
		if got := ch[i]([]byte(want)); got != want {
			t.Errorf("ClickHouse value = %v, want %q", got, want)
		}
	}
}

func TestPostgresUpsertBooleanIntegerBinding(t *testing.T) {
	rows := [][]any{{true, false, int64(7)}, {false, true, nil}}
	src := pgCopyUpsertRows(rows, []int{0})
	for i, want := range []int64{1, 0} {
		if !src.Next() {
			t.Fatal("missing row")
		}
		row, err := src.Values()
		if err != nil || row[0] != want || row[1] != rows[i][1] || row[2] != rows[i][2] || rows[i][0] != (i == 0) {
			t.Fatalf("row %d = %v, err=%v, input=%v", i, row, err, rows[i])
		}
	}
}
