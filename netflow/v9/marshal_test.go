package netflow9

import (
	"bytes"
	"encoding/json"
	"net"
	"strings"
	"testing"
)

func marshalMsg(t *testing.T, values ...interface{}) *Message {
	t.Helper()
	fields := make([]DecodedField, len(values))
	for i, v := range values {
		fields[i] = DecodedField{ID: uint16(i + 1), Value: v}
	}
	return &Message{AgentID: "10.0.0.1", DataSets: [][]DecodedField{fields}}
}

func TestWriteValueAllScalarTypes(t *testing.T) {
	msg := marshalMsg(t,
		uint(1), uint8(2), uint16(3), uint32(4), uint64(5),
		int(-1), int8(-2), int16(-3), int32(-4), int64(-5),
		"text", net.ParseIP("192.0.2.1"),
		net.HardwareAddr{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01},
		[]uint8{0x0a, 0xff},
	)
	var buf bytes.Buffer
	b, err := msg.JSONMarshal(&buf)
	if err != nil {
		t.Fatal("JSONMarshal:", err)
	}

	var out struct {
		DataSets [][]struct {
			I int `json:"I"`
			V any `json:"V"`
		} `json:"DataSets"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("output is not valid JSON: %v\n%s", err, b)
	}
	got := out.DataSets[0]
	want := []any{
		float64(1), float64(2), float64(3), float64(4), float64(5),
		float64(-1), float64(-2), float64(-3), float64(-4), float64(-5),
		"text", "192.0.2.1", "de:ad:be:ef:00:01", "0x0aff",
	}
	if len(got) != len(want) {
		t.Fatalf("got %d fields, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].V != want[i] {
			t.Errorf("field %d: V = %v (%T), want %v", i, got[i].V, got[i].V, want[i])
		}
	}
}

func TestWriteValueFloats(t *testing.T) {
	msg := marshalMsg(t, float32(1.5), float64(-2.25))
	var buf bytes.Buffer
	b, err := msg.JSONMarshal(&buf)
	if err != nil {
		t.Fatal("JSONMarshal:", err)
	}
	var out struct {
		DataSets [][]struct {
			V float64 `json:"V"`
		} `json:"DataSets"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("float output is not valid JSON: %v\n%s", err, b)
	}
	if out.DataSets[0][0].V != 1.5 || out.DataSets[0][1].V != -2.25 {
		t.Errorf("floats = %v, want 1.5 and -2.25", out.DataSets[0])
	}
}

func TestJSONMarshalUnknownTypeFails(t *testing.T) {
	msg := marshalMsg(t, uint(1), struct{ X int }{X: 1})
	var buf bytes.Buffer
	if _, err := msg.JSONMarshal(&buf); err == nil || err != errUknownMarshalDataType {
		t.Errorf("err = %v, want errUknownMarshalDataType", err)
	}
}

func TestWriteValueUnknownTypeDirect(t *testing.T) {
	msg := marshalMsg(t, complex(1, 2))
	var buf bytes.Buffer
	if err := msg.writeValue(&buf, 0, 0); err != errUknownMarshalDataType {
		t.Errorf("writeValue err = %v, want errUknownMarshalDataType", err)
	}
}

func TestEncodeDataSetFlat(t *testing.T) {
	msg := &Message{
		AgentID: "10.0.0.1",
		DataSets: [][]DecodedField{
			{{ID: 8, Value: net.ParseIP("192.0.2.1")}, {ID: 7, Value: uint16(1234)}},
			{{ID: 11, Value: uint16(443)}},
		},
	}
	var buf bytes.Buffer
	buf.WriteString("{")
	if err := msg.encodeDataSetFlat(&buf); err != nil {
		t.Fatal("encodeDataSetFlat:", err)
	}
	buf.WriteString("}")

	var out struct {
		DataSets []map[string]any `json:"DataSets"`
	}
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("flat output is not valid JSON: %v\n%s", err, buf.String())
	}
	if len(out.DataSets) != 2 {
		t.Fatalf("got %d data sets, want 2", len(out.DataSets))
	}
	if out.DataSets[0]["8"] != "192.0.2.1" || out.DataSets[0]["7"] != float64(1234) {
		t.Errorf("first flat data set = %v", out.DataSets[0])
	}
	if out.DataSets[1]["11"] != float64(443) {
		t.Errorf("second flat data set = %v", out.DataSets[1])
	}
}

func TestEncodeDataSetFlatUnknownTypeReturnsError(t *testing.T) {
	msg := marshalMsg(t, map[string]int{"a": 1})
	var buf bytes.Buffer
	if err := msg.encodeDataSetFlat(&buf); err != errUknownMarshalDataType {
		t.Errorf("err = %v, want errUknownMarshalDataType", err)
	}
}

func TestEncodeHeaderFields(t *testing.T) {
	msg := &Message{Header: PacketHeader{Version: 9, Count: 3, SysUpTime: 10, UNIXSecs: 20, SeqNum: 30, SrcID: 40}}
	var buf bytes.Buffer
	msg.encodeHeader(&buf)
	s := buf.String()
	for _, want := range []string{`"Version":9`, `"Count":3`, `"SysUpTime":10`, `"UNIXSecs":20`, `"SeqNum":30`, `"SrcID":40`} {
		if !strings.Contains(s, want) {
			t.Errorf("header JSON %s missing %s", s, want)
		}
	}
}

func TestJSONMarshalWithFlatDataSetsIsValid(t *testing.T) {
	msg := marshalMsg(t, uint32(7), "x")
	var buf bytes.Buffer
	b, err := msg.JSONMarshal(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(b) {
		t.Errorf("invalid JSON: %s", b)
	}
}
