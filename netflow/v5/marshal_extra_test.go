package netflow5

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/knoguchi/vflow/reader"
)

func newTestReader(b []byte) *reader.Reader { return reader.NewReader(b) }

func v5Packet(count uint16) []byte {
	pkt := make([]byte, 24+48*int(count))
	binary.BigEndian.PutUint16(pkt[0:], 5)
	binary.BigEndian.PutUint16(pkt[2:], count)
	return pkt
}

func TestV5ValidateCountBounds(t *testing.T) {
	for _, count := range []uint16{0, 31} {
		_, err := NewDecoder(net.ParseIP("10.0.0.1"), v5Packet(count)).Decode()
		if err == nil || !strings.Contains(err.Error(), "flow count out of bounds") {
			t.Errorf("count %d: err = %v, want out-of-bounds error", count, err)
		}
	}
}

func TestV5DecodeMaxCount(t *testing.T) {
	msg, err := NewDecoder(net.ParseIP("10.0.0.1"), v5Packet(30)).Decode()
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	if len(msg.Flows) != 30 {
		t.Errorf("got %d flows, want 30", len(msg.Flows))
	}
}

func TestV5TruncatedHeaderReturnsError(t *testing.T) {
	pkt := v5Packet(1)
	for n := 0; n < 24; n++ {
		if _, err := NewDecoder(net.ParseIP("10.0.0.1"), pkt[:n]).Decode(); err == nil {
			t.Errorf("header prefix of %d bytes: expected error", n)
		}
	}
}

func TestV5TruncatedFlowRecordReturnsError(t *testing.T) {
	// Count 1 with 47 of the 48 record bytes present.
	pkt := v5Packet(1)[:24+47]
	if _, err := NewDecoder(net.ParseIP("10.0.0.1"), pkt).Decode(); err == nil {
		t.Fatal("expected error for a record cut one byte short")
	}
}

func TestV5FlowRecordUnmarshalFields(t *testing.T) {
	b := make([]byte, 48)
	binary.BigEndian.PutUint32(b[0:], 0x0a000001) // SrcAddr
	binary.BigEndian.PutUint32(b[4:], 0x0a000002) // DstAddr
	binary.BigEndian.PutUint32(b[8:], 0x0a0000fe) // NextHop
	binary.BigEndian.PutUint16(b[12:], 3)         // Input
	binary.BigEndian.PutUint16(b[14:], 4)         // Output
	binary.BigEndian.PutUint32(b[16:], 77)        // PktCount
	binary.BigEndian.PutUint32(b[20:], 88000)     // L3Octets
	binary.BigEndian.PutUint32(b[24:], 1000)      // StartTime
	binary.BigEndian.PutUint32(b[28:], 2000)      // EndTime
	binary.BigEndian.PutUint16(b[32:], 1234)      // SrcPort
	binary.BigEndian.PutUint16(b[34:], 443)       // DstPort
	b[37] = 0x12                                  // TCPFlags
	b[38] = 6                                     // ProtType
	b[39] = 0x10                                  // Tos
	binary.BigEndian.PutUint16(b[40:], 64512)     // SrcAsNum
	binary.BigEndian.PutUint16(b[42:], 65000)     // DstAsNum
	b[44] = 24                                    // SrcMask
	b[45] = 16                                    // DstMask

	var fr FlowRecord
	if err := fr.unmarshal(newTestReader(b)); err != nil {
		t.Fatal("unexpected error:", err)
	}
	if fr.SrcAddr != 0x0a000001 || fr.DstAddr != 0x0a000002 || fr.NextHop != 0x0a0000fe {
		t.Errorf("addresses = %#x %#x %#x", fr.SrcAddr, fr.DstAddr, fr.NextHop)
	}
	if fr.Input != 3 || fr.Output != 4 {
		t.Errorf("interfaces = %d/%d, want 3/4", fr.Input, fr.Output)
	}
	if fr.PktCount != 77 || fr.L3Octets != 88000 {
		t.Errorf("counters = %d/%d, want 77/88000", fr.PktCount, fr.L3Octets)
	}
	if fr.StartTime != 1000 || fr.EndTime != 2000 {
		t.Errorf("times = %d/%d, want 1000/2000", fr.StartTime, fr.EndTime)
	}
	if fr.SrcPort != 1234 || fr.DstPort != 443 || fr.TCPFlags != 0x12 || fr.ProtType != 6 || fr.Tos != 0x10 {
		t.Errorf("ports/flags/proto/tos = %d %d %#x %d %#x", fr.SrcPort, fr.DstPort, fr.TCPFlags, fr.ProtType, fr.Tos)
	}
	if fr.SrcAsNum != 64512 || fr.DstAsNum != 65000 || fr.SrcMask != 24 || fr.DstMask != 16 {
		t.Errorf("as/mask = %d %d %d %d", fr.SrcAsNum, fr.DstAsNum, fr.SrcMask, fr.DstMask)
	}
}

func TestV5FlowRecordUnmarshalTruncatedEveryOffset(t *testing.T) {
	full := make([]byte, 48)
	for n := 0; n < 48; n++ {
		var fr FlowRecord
		if err := fr.unmarshal(newTestReader(full[:n])); err == nil {
			t.Errorf("record prefix %d bytes: expected error", n)
		}
	}
}

func TestV5JSONMarshalDecodedFlows(t *testing.T) {
	msg, err := NewDecoder(net.ParseIP("114.23.3.231"), TestV5FlowPacket).Decode()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	b, err := msg.JSONMarshal(&buf)
	if err != nil {
		t.Fatal("JSONMarshal:", err)
	}
	var out struct {
		AgentID string `json:"AgentID"`
		Header  struct {
			Count int `json:"Count"`
		} `json:"Header"`
		Flows []json.RawMessage `json:"Flows"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("output is not valid JSON: %v", err)
	}
	if out.AgentID != "114.23.3.231" || out.Header.Count != 29 || len(out.Flows) != 29 {
		t.Errorf("agent=%q count=%d flows=%d", out.AgentID, out.Header.Count, len(out.Flows))
	}
}

func TestV5JSONMarshalNoFlows(t *testing.T) {
	msg := &Message{AgentID: "10.0.0.1"}
	var buf bytes.Buffer
	b, err := msg.JSONMarshal(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"Flows":[]`) {
		t.Errorf("output = %s, want empty Flows array", b)
	}
}

func TestV5CombineErrors(t *testing.T) {
	if err := combineErrors(); err != nil {
		t.Errorf("no errors: got %v, want nil", err)
	}
	base := errors.New("only")
	if err := combineErrors(base); err != base {
		t.Errorf("single error: got %v, want the same error", err)
	}
	multi := combineErrors(errors.New("first"), errors.New("second"))
	if multi == nil || !strings.Contains(multi.Error(), "- first") || !strings.Contains(multi.Error(), "- second") {
		t.Errorf("multiple errors: got %v", multi)
	}
}
