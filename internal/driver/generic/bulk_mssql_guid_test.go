package generic

import (
	"bytes"
	"strings"
	"testing"

	"github.com/johndauphine/dmt/v5/internal/driver"
)

// The documented SQL Server example: '6F9619FF-8B86-D011-B42D-00C04FC964FF'
// is stored with its first three groups byte-reversed.
var exampleGUIDWire = []byte{0xFF, 0x19, 0x96, 0x6F, 0x86, 0x8B, 0x11, 0xD0,
	0xB4, 0x2D, 0x00, 0xC0, 0x4F, 0xC9, 0x64, 0xFF}

func TestMSSQLGUIDWireBytes(t *testing.T) {
	for _, text := range []string{
		"6f9619ff-8b86-d011-b42d-00c04fc964ff",
		"6F9619FF-8B86-D011-B42D-00C04FC964FF",
		"{6F9619FF-8B86-D011-B42D-00C04FC964FF}",
	} {
		got, err := mssqlGUIDWireBytes(text)
		if err != nil || !bytes.Equal(got, exampleGUIDWire) {
			t.Fatalf("mssqlGUIDWireBytes(%q) = %x, %v; want %x", text, got, err, exampleGUIDWire)
		}
	}
	for _, bad := range []string{"", "not-a-uuid", "6f9619ff8b86d011b42d00c04fc964ff", "6f9619ff-8b86-d011-b42d-00c04fc964fg"} {
		if _, err := mssqlGUIDWireBytes(bad); err == nil {
			t.Fatalf("mssqlGUIDWireBytes(%q) succeeded, want error", bad)
		}
	}
}

// A SQL Server source GUID is rendered as text by the shared value
// converters; writing it back must reproduce the original wire bytes.
func TestMSSQLGUIDWireBytesRoundTripsSourceConverter(t *testing.T) {
	text := driver.DefaultValueConverters([]string{"uniqueidentifier"})[0](exampleGUIDWire)
	got, err := mssqlGUIDWireBytes(text.(string))
	if err != nil || !bytes.Equal(got, exampleGUIDWire) {
		t.Fatalf("round trip of %v = %x, %v; want %x", text, got, err, exampleGUIDWire)
	}
}

func TestConvertGUIDsForBulkCopy(t *testing.T) {
	raw := bytes.Clone(exampleGUIDWire)
	row := []any{
		"6f9619ff-8b86-d011-b42d-00c04fc964ff",         // uuid text → wire bytes
		[]byte("6f9619ff-8b86-d011-b42d-00c04fc964ff"), // text as bytes → wire bytes
		raw,                                    // already wire bytes → unchanged
		nil,                                    // NULL → unchanged
		"6f9619ff-8b86-d011-b42d-00c04fc964ff", // not a GUID column → unchanged
	}
	if err := convertGUIDsForBulkCopy(row, nil, []bool{true, true, true, true, false}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if b, ok := row[i].([]byte); !ok || !bytes.Equal(b, exampleGUIDWire) {
			t.Fatalf("row[%d] = %#v, want wire bytes", i, row[i])
		}
	}
	if !bytes.Equal(row[2].([]byte), exampleGUIDWire) || row[3] != nil {
		t.Fatalf("wire bytes or NULL changed: %#v", row[2:4])
	}
	if s, ok := row[4].(string); !ok || !strings.Contains(s, "-") {
		t.Fatalf("non-GUID column changed: %#v", row[4])
	}

	if err := convertGUIDsForBulkCopy([]any{"oops"}, []string{"owner_id"}, []bool{true}); err == nil || !strings.Contains(err.Error(), "owner_id") {
		t.Fatalf("non-UUID text in a uniqueidentifier column should fail naming the column, got %v", err)
	}
	if err := convertGUIDsForBulkCopy([]any{"oops"}, nil, nil); err != nil {
		t.Fatalf("no GUID columns should leave the row alone: %v", err)
	}
}

func TestHasUUIDSourceColumn(t *testing.T) {
	if !hasUUIDSourceColumn([]string{"int", "UUID"}) || !hasUUIDSourceColumn([]string{"uniqueidentifier"}) {
		t.Fatal("UUID source types not detected")
	}
	if hasUUIDSourceColumn([]string{"int", "char(36)", "varchar"}) {
		t.Fatal("non-UUID source types detected as UUID")
	}
}
