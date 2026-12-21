package sflow

import (
	"bytes"
	"net"
	"testing"
	"time"
)

// sflowDatagram encodes an sFlow v5 datagram header followed by the given
// encoded samples. ipVersion 1 selects an IPv4 agent, 2 an IPv6 agent.
func sflowDatagram(version, ipVersion uint32, samples ...[]byte) []byte {
	w := new(xdrWriter).u32(version).u32(ipVersion)
	if ipVersion == 2 {
		w.raw(net.ParseIP("2001:db8::1").To16())
	} else {
		w.raw(net.IPv4(10, 0, 0, 1).To4())
	}
	w.u32(1). // agent sub id
			u32(7).     // sequence number
			u32(12345). // sys uptime
			u32(uint32(len(samples)))
	return concat(append([][]byte{w.buf}, samples...)...)
}

// counterSampleBody encodes a counter sample body with the given records.
func counterSampleBody(recordsNo uint32, records ...[]byte) []byte {
	w := new(xdrWriter).u32(55).u8(0).u8(0).u8(0).u8(9).u32(recordsNo)
	return concat(append([][]byte{w.buf}, records...)...)
}

func TestSFDecodeDatagramFields(t *testing.T) {
	gen := GenericInterfaceCounters{}
	fillDistinct(&gen)
	flow := flowSampleBody(0)
	counter := counterSampleBody(1, sfRecord(SFGenericInterfaceCounters, xdrEncode(t, gen)))

	data := sflowDatagram(5, 1,
		sfRecord(DataFlowSample, flow),
		sfRecord(DataCounterSample, counter),
	)

	before := time.Now().Unix()
	d := NewSFDecoder(bytes.NewReader(data), nil)
	dg, err := d.SFDecode()
	if err != nil {
		t.Fatal("unexpected error", err)
	}

	if dg.Version != 5 || dg.IPVersion != 1 {
		t.Errorf("version/ipversion = %d/%d, want 5/1", dg.Version, dg.IPVersion)
	}
	if dg.AgentSubID != 1 || dg.SequenceNo != 7 || dg.SysUpTime != 12345 {
		t.Errorf("agent/seq/uptime = %d/%d/%d, want 1/7/12345", dg.AgentSubID, dg.SequenceNo, dg.SysUpTime)
	}
	if dg.SamplesNo != 2 {
		t.Errorf("SamplesNo = %d, want 2", dg.SamplesNo)
	}
	if dg.IPAddress.String() != "10.0.0.1" {
		t.Errorf("IPAddress = %s, want 10.0.0.1", dg.IPAddress)
	}
	if dg.ColTime < before || dg.ColTime > time.Now().Unix() {
		t.Errorf("ColTime = %d, want a current unix time", dg.ColTime)
	}

	if len(dg.Samples) != 1 {
		t.Fatalf("got %d flow samples, want 1", len(dg.Samples))
	}
	if fs := dg.Samples[0].(*FlowSample); fs.SequenceNo != 0xa65cc8eb {
		t.Errorf("flow sample SequenceNo = %#x, want 0xa65cc8eb", fs.SequenceNo)
	}

	if len(dg.Counters) != 1 {
		t.Fatalf("got %d counter samples, want 1", len(dg.Counters))
	}
	cs := dg.Counters[0].(*CounterSample)
	if cs.SequenceNo != 55 || cs.SourceIDIdx != 9 {
		t.Errorf("counter sample seq/idx = %d/%d, want 55/9", cs.SequenceNo, cs.SourceIDIdx)
	}
	if got := cs.Records["GenInt"]; got == nil || *(got.(*GenericInterfaceCounters)) != gen {
		t.Errorf("GenInt = %+v, want %+v", got, gen)
	}
}

func TestSFDecodeIPv6Agent(t *testing.T) {
	data := sflowDatagram(5, 2)
	d := NewSFDecoder(bytes.NewReader(data), nil)
	dg, err := d.SFDecode()
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if dg.IPAddress.String() != "2001:db8::1" {
		t.Errorf("IPAddress = %s, want 2001:db8::1", dg.IPAddress)
	}
	if dg.SamplesNo != 0 || len(dg.Samples) != 0 || len(dg.Counters) != 0 {
		t.Errorf("expected no samples, got %d/%d/%d", dg.SamplesNo, len(dg.Samples), len(dg.Counters))
	}
}

func TestSFDecodeBranches(t *testing.T) {
	flow := sfRecord(DataFlowSample, flowSampleBody(0))
	gen := GenericInterfaceCounters{}
	fillDistinct(&gen)
	counter := sfRecord(DataCounterSample,
		counterSampleBody(1, sfRecord(SFGenericInterfaceCounters, xdrEncode(t, gen))))

	// A flow sample whose declared length (8) is smaller than the bytes its
	// body consumes (the body is 32 bytes).
	shortLen := new(xdrWriter).u32(DataFlowSample).u32(8).raw(flowSampleBody(0)).buf

	// A counter sample whose body is cut short after the header.
	truncatedCounter := new(xdrWriter).u32(DataCounterSample).u32(16).u32(1).u32(0).buf

	tests := []struct {
		name         string
		data         []byte
		filter       []uint32
		wantErr      error
		wantAnyErr   bool
		wantSamples  int
		wantCounters int
		wantDatagram bool
	}{
		{
			name:         "unsupported version",
			data:         sflowDatagram(4, 1),
			wantErr:      errSFVersionNotSupport,
			wantDatagram: false,
		},
		{
			name:       "empty input",
			data:       nil,
			wantAnyErr: true,
		},
		{
			name:       "truncated datagram header",
			data:       []byte{0, 0, 0, 5, 0, 0},
			wantAnyErr: true,
		},
		{
			name:    "sample without length",
			data:    sflowDatagram(5, 1, new(xdrWriter).u32(DataFlowSample).buf),
			wantErr: errDataLengthUnknown,
		},
		{
			name:         "enterprise specific sample is rejected",
			data:         sflowDatagram(5, 1, new(xdrWriter).u32(1<<12|DataFlowSample).u32(0).buf),
			wantErr:      errNoneEnterpriseStandard,
			wantDatagram: false,
		},
		{
			name:         "filtered flow sample is skipped",
			data:         sflowDatagram(5, 1, flow, counter),
			filter:       []uint32{DataFlowSample},
			wantCounters: 1,
			wantDatagram: true,
		},
		{
			name:         "unknown sample type is skipped",
			data:         sflowDatagram(5, 1, sfRecord(99, make([]byte, 8)), counter),
			wantCounters: 1,
			wantDatagram: true,
		},
		{
			name:         "sample length shorter than body",
			data:         sflowDatagram(5, 1, shortLen),
			wantErr:      errSampleLengthInvalid,
			wantSamples:  1,
			wantDatagram: true,
		},
		{
			name:         "truncated counter sample returns datagram",
			data:         sflowDatagram(5, 1, truncatedCounter),
			wantAnyErr:   true,
			wantDatagram: true,
		},
		{
			name:         "all samples decoded",
			data:         sflowDatagram(5, 1, flow, counter),
			wantSamples:  1,
			wantCounters: 1,
			wantDatagram: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := NewSFDecoder(bytes.NewReader(tt.data), tt.filter)
			dg, err := d.SFDecode()

			if tt.wantErr != nil || tt.wantAnyErr {
				if err == nil {
					t.Fatal("expected error")
				}
				if tt.wantErr != nil && err != tt.wantErr {
					t.Errorf("error = %v, want %v", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatal("unexpected error", err)
			}

			if tt.wantDatagram != (dg != nil) {
				t.Fatalf("datagram returned = %v, want %v", dg != nil, tt.wantDatagram)
			}
			if dg == nil {
				return
			}
			if len(dg.Samples) != tt.wantSamples {
				t.Errorf("got %d samples, want %d", len(dg.Samples), tt.wantSamples)
			}
			if len(dg.Counters) != tt.wantCounters {
				t.Errorf("got %d counters, want %d", len(dg.Counters), tt.wantCounters)
			}
		})
	}
}

func TestGetSampleInfoErrors(t *testing.T) {
	tests := []struct {
		name  string
		input []byte
		want  error
	}{
		{"no sample type", nil, nil},
		{"enterprise sample", new(xdrWriter).u32(1<<12 | 2).u32(4).buf, errNoneEnterpriseStandard},
		{"no sample length", new(xdrWriter).u32(2).buf, errDataLengthUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := NewSFDecoder(bytes.NewReader(tt.input), nil)
			_, _, err := d.getSampleInfo()
			if err == nil {
				t.Fatal("expected error")
			}
			if tt.want != nil && err != tt.want {
				t.Errorf("error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestGetSampleInfoValues(t *testing.T) {
	data := new(xdrWriter).u32(DataCounterSample).u32(232).buf
	d := NewSFDecoder(bytes.NewReader(data), nil)
	format, length, err := d.getSampleInfo()
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if format != DataCounterSample || length != 232 {
		t.Errorf("format/length = %d/%d, want %d/232", format, length, DataCounterSample)
	}
}
