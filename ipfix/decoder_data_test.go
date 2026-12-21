package ipfix

import (
	"bytes"
	"encoding/binary"
	"net"
	"reflect"
	"strings"
	"testing"

	"github.com/EdgeCast/vflow/reader"
)

// be16 encodes values as big-endian uint16 words.
func be16(vals ...uint16) []byte {
	b := make([]byte, 2*len(vals))
	for i, v := range vals {
		binary.BigEndian.PutUint16(b[2*i:], v)
	}
	return b
}

// fieldSpec encodes a template field specifier without enterprise number.
func fieldSpec(id, length uint16) []byte {
	return be16(id, length)
}

// template encodes a template record (or options template when opts is set
// to a scope count) followed by its field specifiers.
func template(id uint16, fields ...[]byte) []byte {
	return append(be16(id, uint16(len(fields))), bytes.Join(fields, nil)...)
}

// optsTemplate encodes an options template record.
func optsTemplate(id, fieldCount, scopeCount uint16, fields ...[]byte) []byte {
	return append(be16(id, fieldCount, scopeCount), bytes.Join(fields, nil)...)
}

// ipfixSet wraps body in a set header with the given set ID.
func ipfixSet(id uint16, body ...[]byte) []byte {
	b := bytes.Join(body, nil)
	return append(be16(id, uint16(4+len(b))), b...)
}

// ipfixMsg wraps sets in a version 10 message header.
func ipfixMsg(sets ...[]byte) []byte {
	body := bytes.Join(sets, nil)
	hdr := make([]byte, 16)
	binary.BigEndian.PutUint16(hdr[0:], 10)
	binary.BigEndian.PutUint16(hdr[2:], uint16(16+len(body)))
	binary.BigEndian.PutUint32(hdr[4:], 1600000000)
	binary.BigEndian.PutUint32(hdr[8:], 7)
	binary.BigEndian.PutUint32(hdr[12:], 42)
	return append(hdr, body...)
}

var testIP = net.ParseIP("127.0.0.1")

func TestDecodeDataFixedFields(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(256,
			fieldSpec(8, 4),  // sourceIPv4Address
			fieldSpec(12, 4), // destinationIPv4Address
			fieldSpec(7, 2),  // sourceTransportPort
		)),
		ipfixSet(256, []byte{10, 0, 0, 1}, []byte{10, 0, 0, 2}, be16(443)),
	)

	mCache := GetCache("")
	m, err := NewDecoder(testIP, msg).Decode(mCache)
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	if len(m.DataSets) != 1 {
		t.Fatalf("expected 1 data set, got %d", len(m.DataSets))
	}
	want := []DecodedField{
		{ID: 8, Value: net.IP{10, 0, 0, 1}},
		{ID: 12, Value: net.IP{10, 0, 0, 2}},
		{ID: 7, Value: uint16(443)},
	}
	if !reflect.DeepEqual(m.DataSets[0], want) {
		t.Errorf("data set = %#v, want %#v", m.DataSets[0], want)
	}
	if m.AgentID != "127.0.0.1" {
		t.Errorf("AgentID = %q, want 127.0.0.1", m.AgentID)
	}
	if m.Header.SequenceNo != 7 || m.Header.DomainID != 42 || m.Header.ExportTime != 1600000000 {
		t.Errorf("unexpected header: %+v", m.Header)
	}
}

func TestDecodeDataVariableLength(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(300,
			fieldSpec(371, 65535), // userName (string, variable length)
			fieldSpec(70, 65535),  // mplsTopLabelStackSection (octetArray, variable length)
			fieldSpec(82, 5),      // interfaceName (string, fixed length)
		)),
		ipfixSet(300,
			[]byte{3, 'b', 'o', 'b'},      // 1-byte length prefix
			[]byte{255, 0, 2, 0xab, 0xcd}, // 0xff escape then 2-byte length
			[]byte("eth01"),               // fixed length
		),
	)

	m, err := NewDecoder(testIP, msg).Decode(GetCache(""))
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	want := []DecodedField{
		{ID: 371, Value: "bob"},
		{ID: 70, Value: []byte{0xab, 0xcd}},
		{ID: 82, Value: "eth01"},
	}
	if len(m.DataSets) != 1 || !reflect.DeepEqual(m.DataSets[0], want) {
		t.Errorf("data sets = %#v, want %#v", m.DataSets, want)
	}
}

func TestDecodeDataOptionsTemplate(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(3, optsTemplate(257, 3, 1,
			fieldSpec(130, 4), // scope: exporterIPv4Address
			fieldSpec(144, 4), // exportingProcessId
			fieldSpec(152, 8), // flowStartMilliseconds
		)),
		ipfixSet(257,
			[]byte{10, 1, 1, 1},
			[]byte{0, 0, 0, 9},
			[]byte{0, 0, 0, 0, 0, 0, 3, 232},
		),
	)

	mCache := GetCache("")
	m, err := NewDecoder(testIP, msg).Decode(mCache)
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	want := []DecodedField{
		{ID: 130, Value: net.IP{10, 1, 1, 1}},
		{ID: 144, Value: uint32(9)},
		{ID: 152, Value: uint64(1000)},
	}
	if len(m.DataSets) != 1 || !reflect.DeepEqual(m.DataSets[0], want) {
		t.Errorf("data sets = %#v, want %#v", m.DataSets, want)
	}

	tr, ok := mCache.retrieve(257, testIP, binary.BigEndian.Uint32(msg[12:16]))
	if !ok {
		t.Fatal("options template 257 was not cached")
	}
	if tr.FieldCount != 3 || tr.ScopeFieldCount != 1 || len(tr.FieldSpecifiers) != 2 {
		t.Errorf("cached options template = %+v", tr)
	}
}

func TestDecodeDataEnterpriseElement(t *testing.T) {
	saved := InfoModel
	defer func() { InfoModel = saved }()

	InfoModel = make(IANAInfoModel)
	InfoModel[ElementKey{29305, 1}] = InfoElementEntry{FieldID: 1, Name: "vendorField", Type: Uint32}
	InfoModel[ElementKey{0, 8}] = InfoElementEntry{FieldID: 8, Name: "sourceIPv4Address", Type: Ipv4Address}

	msg := ipfixMsg(
		ipfixSet(2, template(400,
			append(be16(0x8001, 4), []byte{0x00, 0x00, 0x72, 0x79}...), // vendor 29305
			fieldSpec(8, 4), // sourceIPv4Address
		)),
		ipfixSet(400,
			[]byte{0, 0, 0, 5, 10, 0, 0, 1},
			[]byte{0, 0, 0, 6, 10, 0, 0, 2},
		),
	)

	m, err := NewDecoder(testIP, msg).Decode(GetCache(""))
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	want := [][]DecodedField{
		{
			{ID: 1, Value: uint32(5), EnterpriseNo: 29305},
			{ID: 8, Value: net.IP{10, 0, 0, 1}},
		},
		{
			{ID: 1, Value: uint32(6), EnterpriseNo: 29305},
			{ID: 8, Value: net.IP{10, 0, 0, 2}},
		},
	}
	if !reflect.DeepEqual(m.DataSets, want) {
		t.Errorf("data sets = %#v, want %#v", m.DataSets, want)
	}
}

func TestDecodeDataUnknownElement(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(301, fieldSpec(9999, 4))),
		ipfixSet(301, []byte{1, 2, 3, 4}, []byte{5, 6, 7, 8}),
	)

	m, err := NewDecoder(testIP, msg).Decode(GetCache(""))
	if m == nil {
		t.Fatal("expected partial message on non-fatal error")
	}
	if err == nil || !strings.Contains(err.Error(), "IPFIX element key (9999) not exist") {
		t.Errorf("unexpected error: %v", err)
	}
	if len(m.DataSets) != 0 {
		t.Errorf("expected no data sets, got %d", len(m.DataSets))
	}
}

func TestDecodeDataUnknownScopeElement(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(3, optsTemplate(302, 2, 1, fieldSpec(9998, 4), fieldSpec(144, 4))),
		ipfixSet(302, []byte{0, 0, 0, 1}, []byte{0, 0, 0, 2}),
	)

	_, err := NewDecoder(testIP, msg).Decode(GetCache(""))
	if err == nil || !strings.Contains(err.Error(), "IPFIX element key (9998) not exist (scope)") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestDecodeDataEmptyTemplateIsFatal(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(303), template(305)),
		ipfixSet(303, []byte{1, 2, 3, 4}, []byte{5, 6, 7, 8}),
	)

	m, err := NewDecoder(testIP, msg).Decode(GetCache(""))
	if m != nil {
		t.Errorf("expected nil message on fatal error, got %+v", m)
	}
	if err == nil || err.Error() != "failed to decodeData" {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestDecodeDataTruncatedRecordIsFatal(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(304, fieldSpec(8, 4), fieldSpec(12, 4))),
		ipfixSet(304, []byte{10, 0, 0, 1, 10, 0}),
	)

	m, err := NewDecoder(testIP, msg).Decode(GetCache(""))
	if err == nil {
		t.Fatal("expected error for truncated data record")
	}
	if m != nil {
		t.Errorf("expected nil message on fatal error, got %+v", m)
	}
}

func TestDecodeInvalidVersion(t *testing.T) {
	msg := ipfixMsg()
	binary.BigEndian.PutUint16(msg[0:], 9)

	if _, err := NewDecoder(testIP, msg).Decode(GetCache("")); err == nil ||
		err.Error() != "invalid ipfix version (9)" {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestDecodeInvalidSetID(t *testing.T) {
	msg := ipfixMsg(ipfixSet(0, []byte{0, 0, 0, 0}, []byte{0, 0, 0, 0}))

	if _, err := NewDecoder(testIP, msg).Decode(GetCache("")); err == nil ||
		err.Error() != "failed to decodeSet / invalid setID" {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestDecodeReservedSetIsSkipped(t *testing.T) {
	msg := ipfixMsg(ipfixSet(10, []byte{1, 2, 3, 4, 5, 6}))

	m, err := NewDecoder(testIP, msg).Decode(GetCache(""))
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	if len(m.DataSets) != 0 {
		t.Errorf("reserved set produced %d data sets", len(m.DataSets))
	}
}

func TestGetDataLength(t *testing.T) {
	tests := []struct {
		name    string
		length  uint16
		typ     FieldType
		in      []byte
		want    uint16
		wantErr bool
		wantLen int // bytes left unread after the call
	}{
		{"fixed length ignores data", 4, Uint32, []byte{9, 9, 9, 9}, 4, false, 4},
		{"variable string 1-byte prefix", 65535, String, []byte{5, 'x'}, 5, false, 1},
		{"variable octets 1-byte prefix", 65535, OctetArray, []byte{0}, 0, false, 0},
		{"variable string 2-byte prefix", 65535, String, []byte{255, 0x01, 0x00}, 256, false, 0},
		{"variable uint is not prefixed", 65535, Uint32, []byte{1}, 65535, false, 1},
		{"variable string missing prefix", 65535, String, []byte{}, 0, true, 0},
		{"variable string truncated 2-byte prefix", 65535, String, []byte{255, 0x01}, 0, true, 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := &Decoder{raddr: testIP, reader: reader.NewReader(tc.in)}
			got, err := d.getDataLength(tc.length, tc.typ)
			if (err != nil) != tc.wantErr {
				t.Fatalf("getDataLength error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if got != tc.want {
				t.Errorf("getDataLength = %d, want %d", got, tc.want)
			}
			if d.reader.Len() != tc.wantLen {
				t.Errorf("reader left %d bytes, want %d", d.reader.Len(), tc.wantLen)
			}
		})
	}
}
