package netflow9

import (
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
)

func TestDecodeTruncatedDataRecordReturnsError(t *testing.T) {
	// Template 256 needs 12 bytes per record; the data set carries only 6.
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 1)...)
	pkt = append(pkt, flowSet(0, templateBody(256, tpl256...))...)
	pkt = append(pkt, flowSet(256, []byte{1, 2, 3, 4, 5, 6})...)

	_, err := decodeWith(t, net.ParseIP("10.0.0.1"), pkt, GetCache(""))
	if err == nil {
		t.Fatal("expected error for truncated data record")
	}
}

func TestDecodeSetLengthTooShort(t *testing.T) {
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 0)...)
	// FlowSet id 0 with length 2 (< 4) is malformed.
	set := make([]byte, 8)
	binary.BigEndian.PutUint16(set[0:], 0)
	binary.BigEndian.PutUint16(set[2:], 2)
	pkt = append(pkt, set...)

	_, err := decodeWith(t, net.ParseIP("10.0.0.1"), pkt, GetCache(""))
	if err != io.ErrUnexpectedEOF {
		t.Errorf("err = %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestDecodeTruncatedTemplateReturnsError(t *testing.T) {
	// Template 256 declares 4 field specifiers but only one is present.
	body := []byte{0x01, 0x00, 0x00, 0x04, 0x00, 0x08, 0x00, 0x04}
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 1)...)
	pkt = append(pkt, flowSet(0, body)...)

	if _, err := decodeWith(t, net.ParseIP("10.0.0.1"), pkt, GetCache("")); err == nil {
		t.Fatal("expected error for truncated template record")
	}
}

func TestDecodeReservedSetIsSkipped(t *testing.T) {
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 0)...)
	pkt = append(pkt, flowSet(10, []byte{0, 0, 0, 0, 0, 0, 0, 0})...)

	msg, err := decodeWith(t, net.ParseIP("10.0.0.1"), pkt, GetCache(""))
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	if len(msg.DataSets) != 0 {
		t.Errorf("reserved set produced %d data sets, want 0", len(msg.DataSets))
	}
}

func TestDecodeUnknownScopeElementIsNonFatal(t *testing.T) {
	// Options template 300: scope element 9999 is not in the information model.
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 2)...)
	pkt = append(pkt, flowSet(1, optionsTemplateBody(300, []uint16{9999, 4}, []uint16{7, 2}, 2))...)
	pkt = append(pkt, flowSet(300, []byte{1, 2, 3, 4, 0x1f, 0x90, 0, 0})...)

	msg, err := decodeWith(t, net.ParseIP("10.0.0.1"), pkt, GetCache(""))
	if err == nil || !strings.Contains(err.Error(), "(scope)") {
		t.Fatalf("err = %v, want scope element error", err)
	}
	if msg == nil {
		t.Fatal("expected message alongside non-fatal error")
	}
}

func TestDecodeTruncatedPacketPrefixesNeverPanic(t *testing.T) {
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 2)...)
	pkt = append(pkt, flowSet(0, templateBody(256, tpl256...))...)
	pkt = append(pkt, flowSet(256, tpl256Record(net.ParseIP("192.0.2.1"), net.ParseIP("198.51.100.7"), 1, 2))...)

	for n := 0; n < len(pkt); n++ {
		mem := GetCache("")
		_, err := NewDecoder(net.ParseIP("10.0.0.1"), pkt[:n], false).Decode(mem)
		if n < 20 && err == nil {
			t.Errorf("prefix %d bytes: expected header error", n)
		}
	}
}

func TestDecodeOptionsTemplateTruncated(t *testing.T) {
	// Options template declares scope/option lengths beyond the available bytes.
	body := []byte{0x01, 0x2c, 0x00, 0x08, 0x00, 0x08, 0x00, 0x08}
	var pkt []byte
	pkt = append(pkt, pktHeader(9, 1)...)
	pkt = append(pkt, flowSet(1, body)...)

	if _, err := decodeWith(t, net.ParseIP("10.0.0.1"), pkt, GetCache("")); err == nil {
		t.Fatal("expected error for truncated options template")
	}
}
