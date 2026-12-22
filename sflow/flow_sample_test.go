package sflow

import (
	"bytes"
	"net"
	"testing"

	"github.com/knoguchi/vflow/packet"
)

// flowSampleBody encodes a flow sample body (without the sample record header)
// followed by the given records.
func flowSampleBody(recordsNo uint32, records ...[]byte) []byte {
	w := new(xdrWriter).
		u32(0xa65cc8eb).         // sequence number
		u8(0).u8(0).u8(0).u8(0). // source id: type 0, index 0 (3 bytes)
		u32(0x1000).             // sampling rate
		u32(0xcc8ec000).         // sample pool
		u32(2).                  // drops
		u32(0x231).              // input ifIndex
		u32(0x2c3).              // output ifIndex
		u32(recordsNo)
	return concat(append([][]byte{w.buf}, records...)...)
}

// ethernetIPv4UDPFrame returns a 42 byte Ethernet + IPv4 + UDP header stack.
func ethernetIPv4UDPFrame() []byte {
	return []byte{
		// Ethernet: dst, src, ethertype IPv4
		0x00, 0x11, 0x22, 0x33, 0x44, 0x55,
		0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
		0x08, 0x00,
		// IPv4: v4/IHL 5, total length 40, id 0x1234, DF, TTL 64, UDP,
		// checksum 0, src 10.1.2.3, dst 192.168.0.9
		0x45, 0x00, 0x00, 0x28, 0x12, 0x34, 0x40, 0x00, 0x40, 0x11, 0x00, 0x00,
		0x0a, 0x01, 0x02, 0x03,
		0xc0, 0xa8, 0x00, 0x09,
		// UDP: src 53, dst 40000, length 20, checksum 0
		0x00, 0x35, 0x9c, 0x40, 0x00, 0x14, 0x00, 0x00,
	}
}

func TestDecodeFlowSampleFields(t *testing.T) {
	body := flowSampleBody(0)
	fs := new(FlowSample)
	if err := fs.unmarshal(bytes.NewReader(body), false); err != nil {
		t.Fatal("unexpected error", err)
	}

	if fs.SequenceNo != 0xa65cc8eb {
		t.Errorf("SequenceNo = %#x, want 0xa65cc8eb", fs.SequenceNo)
	}
	if fs.SourceID != 0 {
		t.Errorf("SourceID = %d, want 0", fs.SourceID)
	}
	if fs.SamplingRate != 0x1000 {
		t.Errorf("SamplingRate = %#x, want 0x1000", fs.SamplingRate)
	}
	if fs.SamplePool != 0xcc8ec000 {
		t.Errorf("SamplePool = %#x, want 0xcc8ec000", fs.SamplePool)
	}
	if fs.Drops != 2 {
		t.Errorf("Drops = %d, want 2", fs.Drops)
	}
	if fs.Input != 0x231 {
		t.Errorf("Input = %#x, want 0x231", fs.Input)
	}
	if fs.Output != 0x2c3 {
		t.Errorf("Output = %#x, want 0x2c3", fs.Output)
	}
	if fs.RecordsNo != 0 {
		t.Errorf("RecordsNo = %d, want 0", fs.RecordsNo)
	}

	if err := fs.unmarshal(bytes.NewReader(body[:20]), false); err == nil {
		t.Error("expected error on truncated flow sample header")
	}
}

func TestDecodeFlowSampleRecords(t *testing.T) {
	ext := new(xdrWriter).u32(100).u32(3).u32(200).u32(5).buf
	router4 := new(xdrWriter).u32(1).raw(net.IPv4(192, 0, 2, 1).To4()).u32(24).u32(16).buf
	unknown := make([]byte, 12)

	input := flowSampleBody(3,
		sfRecord(SFDataExtSwitch, ext),
		sfRecord(SFDataExtRouter, router4),
		sfRecord(2000, unknown),
	)

	fs, err := decodeFlowSample(bytes.NewReader(input), false)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if fs.RecordsNo != 3 {
		t.Errorf("RecordsNo = %d, want 3", fs.RecordsNo)
	}
	if len(fs.Records) != 2 {
		t.Errorf("got %d records, want 2 (unknown format skipped)", len(fs.Records))
	}

	es, ok := fs.Records["ExtSwitch"].(*ExtSwitchData)
	if !ok {
		t.Fatalf("ExtSwitch = %T, want *ExtSwitchData", fs.Records["ExtSwitch"])
	}
	if es.SrcVlan != 100 || es.DstVlan != 200 {
		t.Errorf("ExtSwitch = %+v, want SrcVlan 100, DstVlan 200", *es)
	}
	if es.SrcPriority != 3 || es.DstPriority != 5 {
		t.Errorf("ExtSwitch priorities = %d/%d, want 3/5", es.SrcPriority, es.DstPriority)
	}

	er, ok := fs.Records["ExtRouter"].(*ExtRouterData)
	if !ok {
		t.Fatalf("ExtRouter = %T, want *ExtRouterData", fs.Records["ExtRouter"])
	}
	if er.NextHop.String() != "192.0.2.1" {
		t.Errorf("NextHop = %s, want 192.0.2.1", er.NextHop)
	}
	if er.SrcMask != 24 || er.DstMask != 16 {
		t.Errorf("masks = %d/%d, want 24/16", er.SrcMask, er.DstMask)
	}
}

func TestDecodeFlowSampleRawHeader(t *testing.T) {
	frame := ethernetIPv4UDPFrame()
	// The 42 byte header is padded with 2 bytes to a multiple of 4 on the wire.
	raw := new(xdrWriter).u32(1).u32(1514).u32(0).u32(uint32(len(frame))).raw(frame).raw([]byte{0, 0}).buf
	input := flowSampleBody(1, sfRecord(SFDataRawHeader, raw))

	fs, err := decodeFlowSample(bytes.NewReader(input), false)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if fs.FrameLength != 1514 {
		t.Errorf("FrameLength = %d, want 1514", fs.FrameLength)
	}
	p, ok := fs.Records["RawHeader"].(*packet.Packet)
	if !ok {
		t.Fatalf("RawHeader = %T, want *packet.Packet", fs.Records["RawHeader"])
	}
	if p.L2.EtherType != packet.EtherTypeIPv4 {
		t.Errorf("EtherType = %#x, want IPv4", p.L2.EtherType)
	}
	if p.L2.SrcMAC != "aa:bb:cc:dd:ee:ff" || p.L2.DstMAC != "00:11:22:33:44:55" {
		t.Errorf("MACs = %s -> %s", p.L2.SrcMAC, p.L2.DstMAC)
	}
	ip, ok := p.L3.(packet.IPv4Header)
	if !ok {
		t.Fatalf("L3 = %T, want IPv4Header", p.L3)
	}
	if ip.Src != "10.1.2.3" || ip.Dst != "192.168.0.9" {
		t.Errorf("IPv4 = %s -> %s, want 10.1.2.3 -> 192.168.0.9", ip.Src, ip.Dst)
	}
	udp, ok := p.L4.(packet.UDPHeader)
	if !ok {
		t.Fatalf("L4 = %T, want UDPHeader", p.L4)
	}
	if udp.SrcPort != 53 || udp.DstPort != 40000 {
		t.Errorf("UDP ports = %d -> %d, want 53 -> 40000", udp.SrcPort, udp.DstPort)
	}
}

func TestDecodeFlowSampleExtRouterIPv6(t *testing.T) {
	addr := net.ParseIP("2001:db8::1").To16()
	router6 := new(xdrWriter).u32(2).raw(addr).u32(64).u32(48).buf
	input := flowSampleBody(1, sfRecord(SFDataExtRouter, router6))

	fs, err := decodeFlowSample(bytes.NewReader(input), false)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	er, ok := fs.Records["ExtRouter"].(*ExtRouterData)
	if !ok {
		t.Fatalf("ExtRouter = %T, want *ExtRouterData", fs.Records["ExtRouter"])
	}
	if er.NextHop.String() != "2001:db8::1" {
		t.Errorf("NextHop = %s, want 2001:db8::1", er.NextHop)
	}
	if er.SrcMask != 64 || er.DstMask != 48 {
		t.Errorf("masks = %d/%d, want 64/48", er.SrcMask, er.DstMask)
	}
}

func TestDecodeFlowSampleErrors(t *testing.T) {
	unknownProto := new(xdrWriter).u32(99).u32(60).u32(0).u32(4).raw([]byte{1, 2, 3, 4}).buf
	tooLong := new(xdrWriter).u32(1).u32(1514).u32(0).u32(1501).buf
	truncatedSwitch := new(xdrWriter).u32(100).u32(3).buf

	tests := []struct {
		name string
		// input is the full flow sample body
		input []byte
		// wantMsg, when set, must equal the returned error message
		wantMsg string
		// wantErr, when set, must be returned exactly
		wantErr error
		// wantPartial is true when the decoder returns the partial sample
		wantPartial bool
	}{
		{
			name:        "unknown raw header protocol",
			input:       flowSampleBody(1, sfRecord(SFDataRawHeader, unknownProto)),
			wantMsg:     "unknown header protocol",
			wantPartial: true,
		},
		{
			name:        "raw header longer than 1500",
			input:       flowSampleBody(1, sfRecord(SFDataRawHeader, tooLong)),
			wantErr:     errMaxOutEthernetLength,
			wantPartial: true,
		},
		{
			name:        "truncated extended switch record",
			input:       flowSampleBody(1, sfRecord(SFDataExtSwitch, truncatedSwitch)),
			wantPartial: true,
		},
		{
			name:  "missing record header",
			input: flowSampleBody(1),
		},
		{
			name:  "truncated flow sample header",
			input: []byte{0, 0, 0, 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, err := decodeFlowSample(bytes.NewReader(tt.input), false)
			if err == nil {
				t.Fatal("expected error")
			}
			if tt.wantErr != nil && err != tt.wantErr {
				t.Errorf("error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantMsg != "" && err.Error() != tt.wantMsg {
				t.Errorf("error = %q, want %q", err, tt.wantMsg)
			}
			if tt.wantPartial != (fs != nil) {
				t.Errorf("partial sample returned = %v, want %v", fs != nil, tt.wantPartial)
			}
		})
	}
}

// A router record shorter than its fixed 8-byte tail must be rejected, not
// turned into a huge allocation by an unsigned length underflow.
func TestExtRouterShortLengthReturnsError(t *testing.T) {
	for _, l := range []uint32{0, 4, 7} {
		er := new(ExtRouterData)
		if err := er.unmarshal(bytes.NewReader(make([]byte, 8)), l); err == nil {
			t.Errorf("length %d: want error, got nil", l)
		}
	}
}
