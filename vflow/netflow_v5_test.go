package main

import (
	"encoding/json"
	"sync"
	"testing"
)

var (
	nf5Once     sync.Once
	nf5Listener *NetflowV5
)

func startNetflowV5(t *testing.T) *NetflowV5 {
	t.Helper()
	nf5Once.Do(func() {
		nf5Listener = NewNetflowV5()
		go nf5Listener.run()
	})
	waitFor(t, "netflow v5 listener", func() bool {
		return nf5Listener.status().Workers > 0
	})
	return nf5Listener
}

func TestNewNetflowV5CopiesOptions(t *testing.T) {
	n := NewNetflowV5()
	if n.port != opts.NetflowV5Port || n.addr != opts.NetflowV5Addr || n.workers != opts.NetflowV5Workers {
		t.Errorf("NewNetflowV5 = port %d addr %q workers %d", n.port, n.addr, n.workers)
	}
}

func TestNetflowV5ListenerDecodesPacket(t *testing.T) {
	n := startNetflowV5(t)

	before := n.status()
	sendUDP(t, opts.NetflowV5Port, v5Packet(2))

	msg := waitMsg(t, netflowV5MQCh)

	var decoded struct {
		AgentID string
		Flows   []json.RawMessage
	}
	if err := json.Unmarshal(msg, &decoded); err != nil {
		t.Fatalf("published message is not JSON: %v", err)
	}
	if len(decoded.Flows) != 2 {
		t.Errorf("published %d flows, want 2", len(decoded.Flows))
	}
	if decoded.AgentID != "127.0.0.1" {
		t.Errorf("AgentID = %q, want 127.0.0.1", decoded.AgentID)
	}

	waitFor(t, "netflow v5 counters", func() bool {
		st := n.status()
		return st.UDPCount > before.UDPCount && st.DecodedCount > before.DecodedCount
	})
}

func TestNetflowV5ListenerDropsUndecodable(t *testing.T) {
	n := startNetflowV5(t)

	before := n.status()
	sendUDP(t, opts.NetflowV5Port, []byte{0x00, 0x09, 0x00, 0x01}) // version 9, not v5

	waitFor(t, "udp count for junk v5 datagram", func() bool {
		return n.status().UDPCount > before.UDPCount
	})
	expectNoMsg(t, netflowV5MQCh)
	if n.status().DecodedCount != before.DecodedCount {
		t.Errorf("junk datagram was counted as decoded")
	}
}

func TestNetflowV5RunDisabledReturns(t *testing.T) {
	opts.NetflowV5Enabled = false
	defer func() { opts.NetflowV5Enabled = true }()

	NewNetflowV5().run()
	NewNetflowV5().shutdown()
}

// Runs last: shutdown closes the shared netflow v5 channel for this binary.
func TestNetflowV5ShutdownStopsListener(t *testing.T) {
	n := startNetflowV5(t)
	n.shutdown()

	if !n.stop.Load() {
		t.Error("shutdown did not set the stop flag")
	}
	select {
	case <-n.done:
	default:
		t.Error("read loop still running after shutdown returned")
	}
	waitClosed(t, netflowV5UDPCh)
}
