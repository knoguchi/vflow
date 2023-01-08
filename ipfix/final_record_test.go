package ipfix

import (
	"net"
	"testing"
)

// A 4-byte data record that ends the message must be decoded, not dropped
// as padding. Template 256 has one field: sourceIPv4Address (element 8, 4 bytes).
func TestDecodeFinalFourByteRecord(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(256, fieldSpec(8, 4))),
		ipfixSet(256, []byte{192, 0, 2, 9}),
	)

	m, err := NewDecoder(net.ParseIP("127.0.0.1"), msg, false).Decode(GetCache(""))
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if len(m.DataSets) != 1 {
		t.Fatalf("got %d data sets, want 1", len(m.DataSets))
	}
	if len(m.DataSets[0]) != 1 {
		t.Fatalf("got %d fields, want 1", len(m.DataSets[0]))
	}
	got, ok := m.DataSets[0][0].Value.(net.IP)
	if !ok || !got.Equal(net.ParseIP("192.0.2.9")) {
		t.Errorf("value = %v, want 192.0.2.9", m.DataSets[0][0].Value)
	}
}
