package sflow

import (
	"bytes"
	"encoding/binary"
	"io"
	"reflect"
	"testing"
)

// xdrWriter builds big-endian XDR style byte fixtures.
type xdrWriter struct {
	buf []byte
}

func (w *xdrWriter) u8(v byte) *xdrWriter {
	w.buf = append(w.buf, v)
	return w
}

func (w *xdrWriter) u32(v uint32) *xdrWriter {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
	return w
}

func (w *xdrWriter) u64(v uint64) *xdrWriter {
	w.buf = binary.BigEndian.AppendUint64(w.buf, v)
	return w
}

func (w *xdrWriter) raw(p []byte) *xdrWriter {
	w.buf = append(w.buf, p...)
	return w
}

func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// sfRecord wraps body in an sFlow record header (format, length).
func sfRecord(format uint32, body []byte) []byte {
	return new(xdrWriter).u32(format).u32(uint32(len(body))).raw(body).buf
}

// xdrEncode encodes a flat struct of uint32/uint64 fields in declaration
// order. The sFlow counter structs declare their fields in RFC order, so
// this yields the wire layout described by each RFC.
func xdrEncode(t *testing.T, v any) []byte {
	t.Helper()
	var buf bytes.Buffer
	rv := reflect.ValueOf(v)
	for i := 0; i < rv.NumField(); i++ {
		f := rv.Field(i)
		switch f.Kind() {
		case reflect.Uint32:
			if err := binary.Write(&buf, binary.BigEndian, uint32(f.Uint())); err != nil {
				t.Fatal(err)
			}
		case reflect.Uint64:
			if err := binary.Write(&buf, binary.BigEndian, f.Uint()); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unsupported field kind %v for %s", f.Kind(), rv.Type().Field(i).Name)
		}
	}
	return buf.Bytes()
}

// fillDistinct sets every numeric field of the struct pointed to by p to a
// distinct non-zero value, so that a swapped or skipped field is detected.
func fillDistinct(p any) {
	rv := reflect.ValueOf(p).Elem()
	for i := 0; i < rv.NumField(); i++ {
		rv.Field(i).SetUint(uint64(i+1) * 257)
	}
}

func TestDecodeCounterRecords(t *testing.T) {
	tests := []struct {
		name   string
		sample any // pointer to the expected, filled struct
		decode func(io.Reader) (any, error)
	}{
		{
			name:   "generic interface counters",
			sample: &GenericInterfaceCounters{},
			decode: func(r io.Reader) (any, error) { return decodeGenericIntCounters(r) },
		},
		{
			name:   "ethernet interface counters",
			sample: &EthernetInterfaceCounters{},
			decode: func(r io.Reader) (any, error) { return decodeEthIntCounters(r) },
		},
		{
			name:   "token ring counters",
			sample: &TokenRingCounters{},
			decode: func(r io.Reader) (any, error) { return decodeTokenRingCounters(r) },
		},
		{
			name:   "100BaseVG counters",
			sample: &VGCounters{},
			decode: func(r io.Reader) (any, error) { return decodeVGCounters(r) },
		},
		{
			name:   "vlan counters",
			sample: &VlanCounters{},
			decode: func(r io.Reader) (any, error) { return decodeVlanCounters(r) },
		},
		{
			name:   "processor counters",
			sample: &ProcessorCounters{},
			decode: func(r io.Reader) (any, error) { return decodedProcessorCounters(r) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fillDistinct(tt.sample)
			enc := xdrEncode(t, reflect.ValueOf(tt.sample).Elem().Interface())

			got, err := tt.decode(bytes.NewReader(enc))
			if err != nil {
				t.Fatal("unexpected error", err)
			}
			if !reflect.DeepEqual(got, tt.sample) {
				t.Errorf("decoded = %+v, want %+v", got, tt.sample)
			}

			// Every truncated prefix must be reported as an error.
			for n := 0; n < len(enc); n++ {
				if _, err := tt.decode(bytes.NewReader(enc[:n])); err == nil {
					t.Errorf("truncated to %d of %d bytes: expected error", n, len(enc))
					break
				}
			}
		})
	}
}

func TestDecodeVlanCountersLiteral(t *testing.T) {
	enc := new(xdrWriter).
		u32(42).           // ID
		u64(0x0102030405). // Octets
		u32(1).            // UnicastPackets
		u32(2).            // MulticastPackets
		u32(3).            // BroadcastPackets
		u32(4).            // Discards
		buf
	vc, err := decodeVlanCounters(bytes.NewReader(enc))
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	want := VlanCounters{ID: 42, Octets: 0x0102030405, UnicastPackets: 1, MulticastPackets: 2, BroadcastPackets: 3, Discards: 4}
	if *vc != want {
		t.Errorf("VlanCounters = %+v, want %+v", *vc, want)
	}
}

func TestDecodeCounterSampleHeader(t *testing.T) {
	// source_id: type 0x02 (ifIndex) with index 0x0a0b0c
	enc := new(xdrWriter).u32(0x1234).u8(0x02).u8(0x0a).u8(0x0b).u8(0x0c).u32(3).buf
	cs := new(CounterSample)
	if err := cs.unmarshal(bytes.NewReader(enc), false); err != nil {
		t.Fatal("unexpected error", err)
	}
	if cs.SequenceNo != 0x1234 {
		t.Errorf("SequenceNo = %#x, want 0x1234", cs.SequenceNo)
	}
	if cs.SourceIDType != 0x02 {
		t.Errorf("SourceIDType = %#x, want 0x02", cs.SourceIDType)
	}
	if cs.SourceIDIdx != 0x0a0b0c {
		t.Errorf("SourceIDIdx = %#x, want 0x0a0b0c", cs.SourceIDIdx)
	}
	if cs.RecordsNo != 3 {
		t.Errorf("RecordsNo = %d, want 3", cs.RecordsNo)
	}

	if err := cs.unmarshal(bytes.NewReader(enc[:5]), false); err == nil {
		t.Error("expected error on truncated counter sample header")
	}
}

func TestDecodeFlowCounter(t *testing.T) {
	gen := GenericInterfaceCounters{}
	fillDistinct(&gen)
	eth := EthernetInterfaceCounters{}
	fillDistinct(&eth)
	tr := TokenRingCounters{}
	fillDistinct(&tr)
	vg := VGCounters{}
	fillDistinct(&vg)
	vlan := VlanCounters{}
	fillDistinct(&vlan)
	proc := ProcessorCounters{CPU5s: 5, CPU1m: 10, CPU5m: 15, TotalMemory: 1 << 33, FreeMemory: 1 << 32}

	w := new(xdrWriter).u32(77).u8(0).u8(0x0a).u8(0x0b).u8(0x0c).u32(7)
	input := w.raw(concat(
		sfRecord(SFGenericInterfaceCounters, xdrEncode(t, gen)),
		sfRecord(SFEthernetInterfaceCounters, xdrEncode(t, eth)),
		sfRecord(SFTokenRingInterfaceCounters, xdrEncode(t, tr)),
		sfRecord(SF100BaseVGInterfaceCounters, xdrEncode(t, vg)),
		sfRecord(SFVLANCounters, xdrEncode(t, vlan)),
		sfRecord(SFProcessorCounters, xdrEncode(t, proc)),
		sfRecord(999, []byte{1, 2, 3, 4, 5, 6, 7, 8}), // unknown, skipped
	)).buf

	cs, err := decodeFlowCounter(bytes.NewReader(input), false)
	if err != nil {
		t.Fatal("unexpected error", err)
	}

	if cs.SequenceNo != 77 || cs.SourceIDIdx != 0x0a0b0c || cs.RecordsNo != 7 {
		t.Errorf("header = seq %d idx %#x records %d, want 77 0xa0b0c 7",
			cs.SequenceNo, cs.SourceIDIdx, cs.RecordsNo)
	}

	wantRecords := map[string]Record{
		"GenInt": &gen,
		"EthInt": &eth,
		"TRInt":  &tr,
		"VGInt":  &vg,
		"Vlan":   &vlan,
		"Proc":   &proc,
	}
	if len(cs.Records) != len(wantRecords) {
		t.Errorf("got %d records, want %d (unknown format must be skipped)", len(cs.Records), len(wantRecords))
	}
	for k, want := range wantRecords {
		got, ok := cs.Records[k]
		if !ok {
			t.Errorf("missing record %q", k)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("record %q = %+v, want %+v", k, got, want)
		}
	}
}

func TestDecodeFlowCounterErrors(t *testing.T) {
	gen := GenericInterfaceCounters{}
	fillDistinct(&gen)
	full := new(xdrWriter).u32(1).u8(0).u8(0).u8(0).u8(1).u32(1).
		u32(SFGenericInterfaceCounters).u32(0).raw(xdrEncode(t, gen)).buf

	tests := []struct {
		name  string
		input []byte
	}{
		{"empty input", nil},
		{"truncated counter header", full[:10]},
		{"missing record header", full[:14]},
		{"truncated record body", full[:len(full)-1]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := decodeFlowCounter(bytes.NewReader(tt.input), false); err == nil {
				t.Error("expected error")
			}
		})
	}
}

func TestDecodeFlowCounterPartialRecordsReturned(t *testing.T) {
	// The first record decodes, the second is truncated. The partially
	// decoded sample must still be returned along with the error.
	gen := GenericInterfaceCounters{}
	fillDistinct(&gen)
	input := new(xdrWriter).u32(1).u8(0).u8(0).u8(0).u8(1).u32(2).
		raw(sfRecord(SFGenericInterfaceCounters, xdrEncode(t, gen))).
		u32(SFVLANCounters).u32(24).u32(1).buf

	cs, err := decodeFlowCounter(bytes.NewReader(input), false)
	if err == nil {
		t.Fatal("expected error for truncated vlan record")
	}
	if cs == nil {
		t.Fatal("expected partial counter sample, got nil")
	}
	if _, ok := cs.Records["GenInt"]; !ok {
		t.Error("expected GenInt record to be kept in partial sample")
	}
}
