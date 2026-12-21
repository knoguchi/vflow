package netflow9

import (
	"net"
	"testing"
)

// A 4-byte record that ends the message must not be dropped as padding.
func TestDecodeFinalFourByteRecord(t *testing.T) {
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 1)...)
	pkt = append(pkt, flowSet(0, templateBody(256, 8, 4))...) // one field: sourceIPv4
	pkt = append(pkt, flowSet(256, []byte{192, 0, 2, 7})...)

	msg, err := decodeWith(t, net.ParseIP("10.0.0.1"), pkt, GetCache(""))
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if len(msg.DataSets) != 1 {
		t.Fatalf("got %d data sets, want 1", len(msg.DataSets))
	}
	if got := fieldValue(t, msg.DataSets[0], 8).(net.IP); !got.Equal(net.ParseIP("192.0.2.7")) {
		t.Errorf("sourceIPv4 = %v, want 192.0.2.7", got)
	}
}
