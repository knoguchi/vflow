package main

import (
	"encoding/json"
	"sync"
	"testing"
)

var (
	sflowOnce     sync.Once
	sflowListener *SFlow
)

// startSFlow runs the sFlow collector once for the whole test binary.
func startSFlow(t *testing.T) *SFlow {
	t.Helper()
	sflowOnce.Do(func() {
		sflowListener = NewSFlow()
		go sflowListener.run()
	})
	// run() sets conn before it starts reading, so wait for it to be bound
	waitFor(t, "sflow listener", func() bool {
		return sflowListener.status().Workers > 0
	})
	return sflowListener
}

func TestNewSFlowCopiesOptions(t *testing.T) {
	s := NewSFlow()
	if s.port != opts.SFlowPort || s.addr != opts.SFlowAddr || s.workers != opts.SFlowWorkers {
		t.Errorf("NewSFlow = port %d addr %q workers %d, want from opts", s.port, s.addr, s.workers)
	}
}

func TestSFlowListenerDecodesDatagram(t *testing.T) {
	s := startSFlow(t)

	before := s.status()
	sendUDP(t, opts.SFlowPort, sflowFixture)

	msg := waitMsg(t, sFlowMQCh)
	var decoded struct {
		Version  uint32
		Counters []json.RawMessage
		Samples  []json.RawMessage
	}
	if err := json.Unmarshal(msg, &decoded); err != nil {
		t.Fatalf("published message is not JSON: %v", err)
	}
	if decoded.Version != 5 {
		t.Errorf("published sFlow version = %d, want 5", decoded.Version)
	}
	if len(decoded.Counters)+len(decoded.Samples) == 0 {
		t.Error("published datagram has no samples or counters")
	}

	waitFor(t, "sflow counters", func() bool {
		st := s.status()
		return st.UDPCount > before.UDPCount && st.DecodedCount > before.DecodedCount
	})
}

func TestSFlowListenerDropsUndecodable(t *testing.T) {
	s := startSFlow(t)

	before := s.status()
	sendUDP(t, opts.SFlowPort, []byte{0x00, 0x00, 0x00, 0x04, 0xff}) // not sFlow v5

	waitFor(t, "udp count for junk datagram", func() bool {
		return s.status().UDPCount > before.UDPCount
	})
	expectNoMsg(t, sFlowMQCh)
	if s.status().DecodedCount != before.DecodedCount {
		t.Errorf("junk datagram was counted as decoded")
	}
}

func TestSFlowRunDisabledReturns(t *testing.T) {
	opts.SFlowEnabled = false
	defer func() { opts.SFlowEnabled = true }()

	// both must return immediately without touching sockets
	NewSFlow().run()
	NewSFlow().shutdown()
}

// Runs last: shutdown closes the shared sFlow channel for this binary.
func TestSFlowShutdownStopsListener(t *testing.T) {
	s := startSFlow(t)
	s.shutdown()

	if !s.stop.Load() {
		t.Error("shutdown did not set the stop flag")
	}
	select {
	case <-s.done:
	default:
		t.Error("read loop still running after shutdown returned")
	}
	waitClosed(t, sFlowUDPCh)
}
