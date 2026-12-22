package netflow9

import (
	"encoding/binary"
	"net"
	"testing"
	"time"
)

// A template with no fields describes records of zero bytes. Decoding a data
// set that uses it must not loop forever, and must report the bad template.
func TestZeroLengthTemplateDoesNotHang(t *testing.T) {
	b := make([]byte, 20)
	binary.BigEndian.PutUint16(b[0:], 9)
	binary.BigEndian.PutUint16(b[2:], 2)
	// template flowset (id 0, length 8): template 256 with 0 fields
	b = append(b, 0, 0, 0, 8, 1, 0, 0, 0)
	// data flowset (id 256, length 8) with 4 bytes of data
	b = append(b, 1, 0, 0, 8, 0, 0, 0, 1)

	type result struct {
		msg *Message
		err error
	}
	done := make(chan result, 1)
	go func() {
		mem := GetCache(t.TempDir() + "/tpl.cache")
		msg, err := NewDecoder(net.ParseIP("10.0.0.1"), b, false).Decode(mem)
		done <- result{msg, err}
	}()

	select {
	case r := <-done:
		if r.err == nil {
			t.Error("want an error for the zero-length template, got nil")
		}
		if r.msg != nil && len(r.msg.DataSets) != 0 {
			t.Errorf("zero-length records produced %d data sets, want 0", len(r.msg.DataSets))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Decode did not return: zero-length template loops forever")
	}
}
