package main

import (
	"net"
	"strings"
	"sync"
	"testing"
)

var (
	nf9Once     sync.Once
	nf9Listener *NetflowV9
)

func startNetflowV9(t *testing.T) *NetflowV9 {
	t.Helper()
	nf9Once.Do(func() {
		nf9Listener = NewNetflowV9()
		go nf9Listener.run()
	})
	waitFor(t, "netflow v9 listener", func() bool {
		return nf9Listener.status().Workers > 0
	})
	return nf9Listener
}

func TestNewNetflowV9CopiesOptions(t *testing.T) {
	n := NewNetflowV9()
	if n.port != opts.NetflowV9Port || n.addr != opts.NetflowV9Addr || n.workers != opts.NetflowV9Workers {
		t.Errorf("NewNetflowV9 = port %d addr %q workers %d", n.port, n.addr, n.workers)
	}
}

func TestNetflowV9ListenerTemplateThenData(t *testing.T) {
	n := startNetflowV9(t)
	before := n.status()

	// the template arrives first; no data is published for it
	sendUDP(t, opts.NetflowV9Port, nf9Packet(net.IPv4(10, 0, 0, 1), net.IPv4(192, 168, 0, 1), false))
	waitFor(t, "template packet counted", func() bool {
		return n.status().UDPCount > before.UDPCount
	})
	expectNoMsg(t, netflowV9MQCh)

	// a data packet for the cached template is decoded and published
	sendUDP(t, opts.NetflowV9Port, nf9Packet(net.IPv4(10, 0, 0, 1), net.IPv4(192, 168, 0, 1), true))

	msg := string(waitMsg(t, netflowV9MQCh))
	for _, want := range []string{`"AgentID":"127.0.0.1"`, "10.0.0.1", "192.168.0.1"} {
		if !strings.Contains(msg, want) {
			t.Errorf("published message missing %q: %s", want, msg)
		}
	}

	waitFor(t, "netflow v9 decoded count", func() bool {
		return n.status().DecodedCount > before.DecodedCount
	})
}

func TestNetflowV9ListenerDropsUndecodable(t *testing.T) {
	n := startNetflowV9(t)

	before := n.status()
	sendUDP(t, opts.NetflowV9Port, []byte{0x00, 0x05, 0x00, 0x01}) // version 5, not v9

	waitFor(t, "udp count for junk v9 datagram", func() bool {
		return n.status().UDPCount > before.UDPCount
	})
	expectNoMsg(t, netflowV9MQCh)
	if n.status().DecodedCount != before.DecodedCount {
		t.Errorf("junk datagram was counted as decoded")
	}
}

func TestNetflowV9RunDisabledReturns(t *testing.T) {
	opts.NetflowV9Enabled = false
	defer func() { opts.NetflowV9Enabled = true }()

	NewNetflowV9().run()
	NewNetflowV9().shutdown()
}

// Runs last: shutdown closes the shared netflow v9 channel for this binary.
func TestNetflowV9ShutdownStopsListener(t *testing.T) {
	n := startNetflowV9(t)
	n.shutdown()

	if !n.stop.Load() {
		t.Error("shutdown did not set the stop flag")
	}
	select {
	case <-n.done:
	default:
		t.Error("read loop still running after shutdown returned")
	}
	waitClosed(t, netflowV9UDPCh)
}
