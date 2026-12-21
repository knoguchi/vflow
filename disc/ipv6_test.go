package discovery

import "testing"

// Listen on an IPv6 address used to cast the IPv6 socket to the IPv4 type and
// panic. Whether the join succeeds depends on the host; the call must not panic.
func TestListenIPv6DoesNotPanic(t *testing.T) {
	d, err := Listen("::1", "0")
	if err != nil {
		t.Logf("Listen returned error (acceptable): %v", err)
		return
	}
	if d == nil {
		t.Fatal("nil Discovery without error")
	}
}
