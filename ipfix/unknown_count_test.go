package ipfix

import (
	"encoding/binary"
	"net"
	"path/filepath"
	"testing"
)

// Template 256 has a known field (sourceIPv4Address, 4 bytes) and an unknown
// field (element 9999, 2 bytes). The data record is 6 bytes.
func unknownElementMessage() []byte {
	b := make([]byte, 16)
	binary.BigEndian.PutUint16(b[0:], 10)
	// template set: id 2, length 16 (set header 4, record header 4, two 4-byte field specifiers)
	b = append(b, 0, 2, 0, 16)
	b = append(b, 1, 0, 0, 2)       // template 256, 2 fields
	b = append(b, 0, 8, 0, 4)       // sourceIPv4Address, 4 bytes
	b = append(b, 0x27, 0x0f, 0, 2) // element 9999, 2 bytes
	// data set: id 256, length 4 + 6 = 10, padded to 12
	b = append(b, 1, 0, 0, 12)
	b = append(b, 10, 0, 0, 1, 0, 7, 0, 0, 0, 0, 0, 0)
	binary.BigEndian.PutUint16(b[2:], uint16(len(b)))
	return b
}

func TestSkippedUnknownElementsCounter(t *testing.T) {
	msg := unknownElementMessage()
	mem := GetCache(filepath.Join(t.TempDir(), "tpl.cache"))

	before := SkippedUnknownElements()
	d := NewDecoder(net.ParseIP("10.0.0.1"), msg, false)
	if _, err := d.Decode(mem); err == nil {
		t.Fatal("skip disabled: want error for unknown element")
	}
	if got := SkippedUnknownElements() - before; got != 0 {
		t.Fatalf("skip disabled: counted %d, want 0", got)
	}

	before = SkippedUnknownElements()
	d = NewDecoder(net.ParseIP("10.0.0.1"), msg, true)
	m, err := d.Decode(mem)
	if err != nil {
		t.Fatal("skip enabled: unexpected error", err)
	}
	if got := SkippedUnknownElements() - before; got != 1 {
		t.Fatalf("skip enabled: counted %d, want 1", got)
	}
	if len(m.DataSets) != 1 || len(m.DataSets[0]) != 1 {
		t.Fatalf("data sets = %v, want one record with the known field only", m.DataSets)
	}
}
