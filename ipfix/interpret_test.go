package ipfix

import (
	"net"
	"reflect"
	"testing"
)

func TestInterpret(t *testing.T) {
	ipv6 := net.ParseIP("2001:db8::1")
	tests := []struct {
		name string
		typ  FieldType
		in   []byte
		want any
	}{
		{"boolean true", Boolean, []byte{1}, true},
		{"boolean false", Boolean, []byte{0}, false},
		{"uint8", Uint8, []byte{0xff}, uint8(255)},
		{"uint16", Uint16, []byte{0x01, 0x02}, uint16(0x0102)},
		{"uint32", Uint32, []byte{0, 0, 1, 0}, uint32(256)},
		{"uint64", Uint64, []byte{0, 0, 0, 0, 0, 0, 1, 0}, uint64(256)},
		{"int8", Int8, []byte{0xff}, int8(-1)},
		{"int16", Int16, []byte{0xff, 0xfe}, int16(-2)},
		{"int32", Int32, []byte{0xff, 0xff, 0xff, 0xfd}, int32(-3)},
		{"int64", Int64, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfc}, int64(-4)},
		{"float32", Float32, []byte{0x3f, 0xc0, 0, 0}, float32(1.5)},
		{"float64", Float64, []byte{0x40, 0x04, 0, 0, 0, 0, 0, 0}, float64(2.5)},
		{"mac address", MacAddress, []byte{0, 1, 2, 3, 4, 5}, net.HardwareAddr{0, 1, 2, 3, 4, 5}},
		{"string", String, []byte("eth0"), "eth0"},
		{"empty string", String, []byte{}, ""},
		{"ipv4", Ipv4Address, []byte{10, 0, 0, 1}, net.IP{10, 0, 0, 1}},
		{"ipv6", Ipv6Address, []byte(ipv6), net.IP(ipv6)},
		{"datetime seconds", DateTimeSeconds, []byte{0, 0, 0, 5}, uint32(5)},
		{"datetime milliseconds", DateTimeMilliseconds, []byte{0, 0, 0, 0, 0, 0, 0, 9}, uint64(9)},
		{"datetime microseconds", DateTimeMicroseconds, []byte{0, 0, 0, 0, 0, 0, 0, 8}, uint64(8)},
		{"datetime nanoseconds", DateTimeNanoseconds, []byte{0, 0, 0, 0, 0, 0, 0, 7}, uint64(7)},
		{"unknown returns raw", Unknown, []byte{1, 2, 3}, []byte{1, 2, 3}},
		{"octet array returns raw", OctetArray, []byte{0xab, 0xcd}, []byte{0xab, 0xcd}},
		{"reduced uint32 is zero-extended", Uint32, []byte{1, 2}, uint32(0x0102)},
		{"reduced uint64 is zero-extended", Uint64, []byte{0x12, 0x34, 0x56}, uint64(0x123456)},
		{"reduced uint16 is zero-extended", Uint16, []byte{7}, uint16(7)},
		{"reduced datetime seconds", DateTimeSeconds, []byte{1, 0}, uint32(256)},
		{"empty uint32 returns raw", Uint32, []byte{}, []byte{}},
		{"reduced signed int is not extended", Int32, []byte{0xff, 0xfe}, []byte{0xff, 0xfe}},
		{"short ipv6 returns raw", Ipv6Address, []byte{1, 2, 3, 4}, []byte{1, 2, 3, 4}},
		{"short mac returns raw", MacAddress, []byte{1}, []byte{1}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := tc.in
			got := Interpret(&b, tc.typ)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("Interpret(%v) = %#v (%T), want %#v (%T)",
					tc.in, got, got, tc.want, tc.want)
			}
		})
	}
}

func TestFieldTypeMinLen(t *testing.T) {
	tests := map[FieldType]int{
		Boolean:              1,
		Uint8:                1,
		Int8:                 1,
		Uint16:               2,
		Int16:                2,
		Uint32:               4,
		Int32:                4,
		Float32:              4,
		DateTimeSeconds:      4,
		Uint64:               8,
		Int64:                8,
		Float64:              8,
		DateTimeMilliseconds: 8,
		DateTimeMicroseconds: 8,
		DateTimeNanoseconds:  8,
		MacAddress:           6,
		Ipv4Address:          4,
		Ipv6Address:          16,
		String:               0,
		OctetArray:           0,
		Unknown:              0,
	}
	for typ, want := range tests {
		if got := typ.minLen(); got != want {
			t.Errorf("FieldType(%d).minLen() = %d, want %d", typ, got, want)
		}
	}
}
