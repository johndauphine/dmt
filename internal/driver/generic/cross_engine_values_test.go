package generic

import (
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
