package ipfix

import (
	"net"
	"testing"
	"time"
)

// A template whose only field has length 0 describes records of zero bytes.
// Decoding a data set that uses it must not loop forever.
func TestZeroLengthKnownFieldDoesNotHang(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(320, fieldSpec(8, 0))),
		ipfixSet(320, []byte{1, 2, 3, 4, 5, 6, 7, 8}),
	)

	done := make(chan struct{})
	go func() {
		defer close(done)
		NewDecoder(net.ParseIP("10.0.0.1"), msg, true).Decode(GetCache(""))
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Decode did not return: zero-length records loop forever")
	}
}
