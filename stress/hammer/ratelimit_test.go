package hammer

import (
	"testing"
	"time"
)

// A zero rate used to block forever on a nil throttle channel. It must return.
func TestSendDataZeroRateReturns(t *testing.T) {
	i := &IPFIX{ch: make(chan Packet, 1), RateLimit: 0}
	done := make(chan struct{})
	go func() {
		i.sendData()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("sendData blocked with RateLimit 0")
	}
	if len(i.ch) != 0 {
		t.Errorf("sent %d packets with RateLimit 0, want none", len(i.ch))
	}
}
