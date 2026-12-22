package main

import (
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	ipfixOnce     sync.Once
	ipfixListener *IPFIX
)

func startIPFIX(t *testing.T) *IPFIX {
	t.Helper()
	ipfixOnce.Do(func() {
		ipfixListener = NewIPFIX()
		go ipfixListener.run()
	})
	waitFor(t, "ipfix listener", func() bool {
		return ipfixListener.status().Workers > 0
	})
	return ipfixListener
}

func TestNewIPFIXCopiesOptions(t *testing.T) {
	i := NewIPFIX()
	if i.port != opts.IPFIXPort || i.addr != opts.IPFIXAddr || i.workers != opts.IPFIXWorkers {
		t.Errorf("NewIPFIX = port %d addr %q workers %d", i.port, i.addr, i.workers)
	}
}

func TestIPFIXListenerDecodesMessage(t *testing.T) {
	i := startIPFIX(t)
	before := i.status()

	sendUDP(t, opts.IPFIXPort, ipfixTemplateAndData(net.IPv4(10, 1, 1, 1), net.IPv4(172, 16, 0, 9)))

	msg := string(waitMsg(t, ipfixMQCh))
	for _, want := range []string{"10.1.1.1", "172.16.0.9"} {
		if !strings.Contains(msg, want) {
			t.Errorf("published message missing %q: %s", want, msg)
		}
	}

	waitFor(t, "ipfix decoded count", func() bool {
		st := i.status()
		return st.UDPCount > before.UDPCount && st.DecodedCount > before.DecodedCount
	})
}

func TestIPFIXListenerTemplateOnlyPublishesNothing(t *testing.T) {
	i := startIPFIX(t)
	before := i.status()

	// template set without a data set: decoded but nothing to publish
	tplOnly := ipfixTemplateAndData(net.IPv4(0, 0, 0, 0), net.IPv4(0, 0, 0, 0))
	tplOnly = tplOnly[:16+16] // header + template set only
	tplOnly[2], tplOnly[3] = 0, byte(len(tplOnly))
	sendUDP(t, opts.IPFIXPort, tplOnly)

	waitFor(t, "template-only datagram counted", func() bool {
		return i.status().UDPCount > before.UDPCount
	})
	expectNoMsg(t, ipfixMQCh)
}

func TestIPFIXListenerDropsUndecodable(t *testing.T) {
	i := startIPFIX(t)
	before := i.status()

	sendUDP(t, opts.IPFIXPort, []byte("not ipfix at all"))

	waitFor(t, "udp count for junk ipfix datagram", func() bool {
		return i.status().UDPCount > before.UDPCount
	})
	expectNoMsg(t, ipfixMQCh)
}

func TestIPFIXRunDisabledReturns(t *testing.T) {
	opts.IPFIXEnabled = false
	defer func() { opts.IPFIXEnabled = true }()

	NewIPFIX().run()
	NewIPFIX().shutdown()
}

// Runs last: shutdown closes the shared IPFIX channel and dumps the template
// cache to the file set in testOptions.
func TestIPFIXShutdownStopsListener(t *testing.T) {
	i := startIPFIX(t)

	// A decoding worker that is still running when shutdown closes the UDP channel.
	// It sends after a delay, so a shutdown that closes the MQ channel without
	// waiting for it panics here.
	workerDone := make(chan struct{})
	release := make(chan struct{})
	ipfixWorkers.Go(func() {
		defer close(workerDone)
		<-ipfixUDPCh
		<-release
		select {
		case ipfixMQCh <- []byte("late"):
		default:
		}
	})

	shutdownDone := make(chan struct{})
	go func() {
		i.shutdown()
		close(shutdownDone)
	}()
	waitFor(t, "ipfix shutdown to start", func() bool { return i.stop.Load() })
	close(release)

	select {
	case <-shutdownDone:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not return")
	}
	select {
	case <-workerDone:
	default:
		t.Error("shutdown returned while the worker was still running")
	}
	waitClosed(t, ipfixMQCh)
	select {
	case <-i.done:
	default:
		t.Error("read loop still running after shutdown returned")
	}
	waitClosed(t, ipfixUDPCh)
	if _, err := os.Stat(opts.IPFIXTplCacheFile); err != nil {
		t.Errorf("template cache not dumped: %v", err)
	}
}
