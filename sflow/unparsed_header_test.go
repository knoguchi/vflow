package sflow

import (
	"bytes"
	"testing"
)

// A sample whose raw header has an EtherType the packet package cannot decode
// must not discard the other samples in the same datagram.
func TestUnparsedHeaderKeepsDatagram(t *testing.T) {
	arp := ethernetIPv4UDPFrame()
	arp[12], arp[13] = 0x08, 0x06 // ARP
	rawARP := new(xdrWriter).u32(1).u32(60).u32(0).u32(uint32(len(arp))).raw(arp).raw(make([]byte, (4-len(arp)%4)%4)).buf

	good := ethernetIPv4UDPFrame()
	rawGood := new(xdrWriter).u32(1).u32(1514).u32(0).u32(uint32(len(good))).raw(good).raw(make([]byte, (4-len(good)%4)%4)).buf

	s1 := flowSampleBody(1, sfRecord(SFDataRawHeader, rawARP))
	s2 := flowSampleBody(1, sfRecord(SFDataRawHeader, rawGood))
	input := sflowDatagram(5, 1, sfRecord(DataFlowSample, s1), sfRecord(DataFlowSample, s2))

	d := NewSFDecoder(bytes.NewReader(input), nil)
	dg, err := d.SFDecode()
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if len(dg.Samples) != 2 {
		t.Fatalf("samples = %d, want 2", len(dg.Samples))
	}

	first := dg.Samples[0].(*FlowSample)
	if first.FrameLength != 60 {
		t.Errorf("unparsed sample FrameLength = %d, want 60", first.FrameLength)
	}
	if _, ok := first.Records["RawHeader"]; ok {
		t.Error("unparsed sample has a RawHeader record, want none")
	}

	second := dg.Samples[1].(*FlowSample)
	if _, ok := second.Records["RawHeader"]; !ok {
		t.Error("valid sample lost its RawHeader record")
	}
}

// A raw header with an unknown header protocol is kept as a sample without its
// header record, and it is not a decode error.
func TestUnknownHeaderProtocolKeepsSample(t *testing.T) {
	raw := new(xdrWriter).u32(999).u32(60).u32(0).u32(4).raw([]byte{1, 2, 3, 4}).buf
	fs, err := decodeFlowSample(bytes.NewReader(flowSampleBody(1, sfRecord(SFDataRawHeader, raw))), false)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if fs.FrameLength != 60 {
		t.Errorf("FrameLength = %d, want 60", fs.FrameLength)
	}
	if _, ok := fs.Records["RawHeader"]; ok {
		t.Error("RawHeader present for an unknown header protocol")
	}
}
