package ipfix

import (
	"bytes"
	"testing"
)

// TestRFC9740And9870Elements checks the IPFIX information elements added by
// RFC 9740 (IPv6 extension headers, TCP options) and RFC 9870 (UDP options)
// against the names, IDs, and abstract data types in those documents.
func TestRFC9740And9870Elements(t *testing.T) {
	tests := []struct {
		id   uint16
		name string
		typ  string
	}{
		{513, "ipv6ExtensionHeaderType", "unsigned8"},
		{514, "ipv6ExtensionHeaderCount", "unsigned8"},
		{515, "ipv6ExtensionHeadersFull", "unsigned256"},
		{516, "ipv6ExtensionHeaderTypeCountList", "subTemplateList"},
		{517, "ipv6ExtensionHeadersLimit", "boolean"},
		{518, "ipv6ExtensionHeadersChainLength", "unsigned32"},
		{519, "ipv6ExtensionHeaderChainLengthList", "subTemplateList"},
		{520, "tcpOptionsFull", "unsigned256"},
		{521, "tcpSharedOptionExID16", "unsigned16"},
		{522, "tcpSharedOptionExID32", "unsigned32"},
		{523, "tcpSharedOptionExID16List", "basicList"},
		{524, "tcpSharedOptionExID32List", "basicList"},
		{525, "udpSafeOptions", "unsigned256"},
		{526, "udpUnsafeOptions", "unsigned64"},
		{527, "udpExID", "unsigned16"},
		{528, "udpSafeExIDList", "basicList"},
		{529, "udpUnsafeExIDList", "basicList"},
	}

	for _, tt := range tests {
		e, ok := InfoModel[ElementKey{0, tt.id}]
		if !ok {
			t.Errorf("element %d missing from InfoModel", tt.id)
			continue
		}
		if e.Name != tt.name {
			t.Errorf("element %d name = %q, want %q", tt.id, e.Name, tt.name)
		}
		if e.Type != FieldTypes[tt.typ] {
			t.Errorf("element %d (%s) type = %v, want %s", tt.id, tt.name, e.Type, tt.typ)
		}
	}
}

// TestInterpretUnsigned256 checks that 256-bit flag sets are returned as the
// raw 32 octets, and that short input is returned unchanged.
func TestInterpretUnsigned256(t *testing.T) {
	full := bytes.Repeat([]byte{0xab}, 32)
	b := append([]byte(nil), full...)
	got, ok := Interpret(&b, Unsigned256).([]byte)
	if !ok || !bytes.Equal(got, full) {
		t.Errorf("Interpret(32 bytes) = %v, want the same 32 bytes", got)
	}

	short := []byte{0x01, 0x02}
	gotShort, ok := Interpret(&short, Unsigned256).([]byte)
	if !ok || !bytes.Equal(gotShort, []byte{0x01, 0x02}) {
		t.Errorf("Interpret(short) = %v, want raw input", gotShort)
	}
}
