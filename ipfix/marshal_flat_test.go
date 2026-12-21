package ipfix

import (
	"bytes"
	"encoding/json"
	"net"
	"testing"
)

func TestEncodeDataSetFlat(t *testing.T) {
	m := Message{
		DataSets: [][]DecodedField{
			{
				{ID: 8, Value: net.IP{10, 0, 0, 1}},
				{ID: 4, Value: uint8(6)},
			},
			{
				{ID: 152, Value: uint64(1483484685331)},
			},
		},
	}

	var b bytes.Buffer
	if err := m.encodeDataSetFlat(&b); err != nil {
		t.Fatal("unexpected error:", err)
	}

	want := `"DataSets":[{"8":"10.0.0.1","4":6},{"152":1483484685331}]`
	if got := b.String(); got != want {
		t.Errorf("encodeDataSetFlat = %s, want %s", got, want)
	}

	var parsed struct {
		DataSets []map[string]interface{}
	}
	if err := json.Unmarshal([]byte("{"+want+"}"), &parsed); err != nil {
		t.Fatal("output is not valid JSON:", err)
	}
	if len(parsed.DataSets) != 2 || parsed.DataSets[0]["8"] != "10.0.0.1" {
		t.Errorf("unexpected parsed DataSets: %v", parsed.DataSets)
	}
}

func TestEncodeDataSetFlatEmpty(t *testing.T) {
	var m Message
	var b bytes.Buffer
	if err := m.encodeDataSetFlat(&b); err != nil {
		t.Fatal("unexpected error:", err)
	}
	if got := b.String(); got != `"DataSets":[]` {
		t.Errorf("encodeDataSetFlat on empty message = %s", got)
	}
}

func TestEncodeDataSetFlatUnknownType(t *testing.T) {
	m := Message{
		DataSets: [][]DecodedField{
			{{ID: 1, Value: struct{}{}}},
		},
	}
	var b bytes.Buffer
	if err := m.encodeDataSetFlat(&b); err != errUknownMarshalDataType {
		t.Errorf("expected errUknownMarshalDataType, got %v", err)
	}
}

func TestWriteValue(t *testing.T) {
	tests := []struct {
		name  string
		value interface{}
		want  string
	}{
		{"uint", uint(7), "7"},
		{"uint8", uint8(255), "255"},
		{"uint16", uint16(65535), "65535"},
		{"uint32", uint32(4294967295), "4294967295"},
		{"uint64", uint64(18446744073709551615), "18446744073709551615"},
		{"int", int(-7), "-7"},
		{"int8", int8(-128), "-128"},
		{"int16", int16(-300), "-300"},
		{"int32", int32(-70000), "-70000"},
		{"int64", int64(-9000000000), "-9000000000"},
		{"float32", float32(1.5), `1.5E+00`},
		{"float64", float64(2.5), `2.5E+00`},
		{"string", "eth0", `"eth0"`},
		{"ipv4", net.IP{192, 168, 1, 2}, `"192.168.1.2"`},
		{"mac", net.HardwareAddr{0xde, 0xad, 0xbe, 0xef, 0, 1}, `"de:ad:be:ef:00:01"`},
		{"octets", []uint8{0x10, 0xff}, `"0x10ff"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := Message{DataSets: [][]DecodedField{{{ID: 1, Value: tc.value}}}}
			var b bytes.Buffer
			if err := m.writeValue(&b, 0, 0); err != nil {
				t.Fatal("unexpected error:", err)
			}
			if got := b.String(); got != tc.want {
				t.Errorf("writeValue(%#v) = %s, want %s", tc.value, got, tc.want)
			}
		})
	}
}

func TestWriteValueUnknownType(t *testing.T) {
	m := Message{DataSets: [][]DecodedField{{{ID: 1, Value: []int{1}}}}}
	var b bytes.Buffer
	if err := m.writeValue(&b, 0, 0); err != errUknownMarshalDataType {
		t.Errorf("expected errUknownMarshalDataType, got %v", err)
	}
}

func TestJSONMarshalUnknownType(t *testing.T) {
	m := Message{DataSets: [][]DecodedField{{{ID: 1, Value: struct{}{}}}}}
	var b bytes.Buffer
	out, err := m.JSONMarshal(&b)
	if err != errUknownMarshalDataType {
		t.Errorf("expected errUknownMarshalDataType, got %v", err)
	}
	if out != nil {
		t.Errorf("expected nil output on error, got %s", out)
	}
}
