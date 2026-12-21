package main

import (
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"
)

// fakeSender stands in for the raw socket. Each Send records a copy of the
// packet and then returns err, which ends the mirror loop.
type fakeSender struct {
	sent chan []byte
	err  error
}

func (f fakeSender) Send(b []byte) error {
	f.sent <- append([]byte(nil), b...)
	return f.err
}

// useFakeSender swaps the raw socket opener for the test.
func useFakeSender(t *testing.T, f fakeSender) {
	t.Helper()
	old := newRawSender
	newRawSender = func(net.IP) (rawSender, error) { return f, nil }
	t.Cleanup(func() { newRawSender = old })
}

var errSendStop = errors.New("stop after first send")

// pooledBody copies payload into a buffer with full UDP capacity, the way the
// listeners hand datagrams over, since the mirror returns it to the pool.
func pooledBody(payload []byte) []byte {
	b := make([]byte, 1500)
	copy(b, payload)
	return b[:len(payload)]
}

func recvPacket(t *testing.T, ch <-chan []byte) []byte {
	t.Helper()
	select {
	case p := <-ch:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("no mirrored packet was sent")
		return nil
	}
}

func TestMirrorSFlowIPv4Frame(t *testing.T) {
	sent := make(chan []byte, 1)
	useFakeSender(t, fakeSender{sent: sent, err: errSendStop})

	src := net.ParseIP("10.1.1.1")
	dst := net.ParseIP("192.0.2.10")
	payload := []byte("sflow-payload")

	ch := make(chan SFUDPMsg, 1)
	errc := make(chan error, 1)
	go func() { errc <- mirrorSFlow(dst, 6343, ch) }()
	ch <- SFUDPMsg{raddr: &net.UDPAddr{IP: src, Port: 40000}, body: pooledBody(payload)}

	pkt := recvPacket(t, sent)

	if pkt[0]>>4 != 4 {
		t.Fatalf("IP version = %d, want 4", pkt[0]>>4)
	}
	if got := binary.BigEndian.Uint16(pkt[2:4]); int(got) != 20+8+len(payload) {
		t.Errorf("IP total length = %d, want %d", got, 20+8+len(payload))
	}
	if pkt[9] != 17 {
		t.Errorf("IP protocol = %d, want 17 (UDP)", pkt[9])
	}
	if !net.IP(pkt[12:16]).Equal(src) || !net.IP(pkt[16:20]).Equal(dst) {
		t.Errorf("IP addresses = %v -> %v, want %v -> %v", net.IP(pkt[12:16]), net.IP(pkt[16:20]), src, dst)
	}
	if got := binary.BigEndian.Uint16(pkt[20:22]); got != 55118 {
		t.Errorf("UDP source port = %d, want 55118", got)
	}
	if got := binary.BigEndian.Uint16(pkt[22:24]); got != 6343 {
		t.Errorf("UDP destination port = %d, want 6343", got)
	}
	if string(pkt[28:]) != string(payload) {
		t.Errorf("payload = %q, want %q", pkt[28:], payload)
	}

	if err := <-errc; err != errSendStop {
		t.Errorf("mirrorSFlow returned %v, want the send error", err)
	}
}

func TestMirrorSFlowIPv6Frame(t *testing.T) {
	sent := make(chan []byte, 1)
	useFakeSender(t, fakeSender{sent: sent, err: errSendStop})

	src := net.ParseIP("2001:db8::1")
	dst := net.ParseIP("2001:db8::10")
	payload := []byte("v6")

	ch := make(chan SFUDPMsg, 1)
	errc := make(chan error, 1)
	go func() { errc <- mirrorSFlow(dst, 6343, ch) }()
	ch <- SFUDPMsg{raddr: &net.UDPAddr{IP: src, Port: 40000}, body: pooledBody(payload)}

	pkt := recvPacket(t, sent)

	if pkt[0]>>4 != 6 {
		t.Fatalf("IP version = %d, want 6", pkt[0]>>4)
	}
	if pkt[6] != 17 {
		t.Errorf("next header = %d, want 17 (UDP)", pkt[6])
	}
	if !net.IP(pkt[8:24]).Equal(src) || !net.IP(pkt[24:40]).Equal(dst) {
		t.Errorf("IPv6 addresses = %v -> %v, want %v -> %v", net.IP(pkt[8:24]), net.IP(pkt[24:40]), src, dst)
	}
	// the UDP header follows the 40-byte IPv6 header
	if got := binary.BigEndian.Uint16(pkt[42:44]); got != 6343 {
		t.Errorf("UDP destination port = %d, want 6343", got)
	}
	if got := binary.BigEndian.Uint16(pkt[44:46]); int(got) != 8+len(payload) {
		t.Errorf("UDP length = %d, want %d", got, 8+len(payload))
	}
	if string(pkt[48:]) != string(payload) {
		t.Errorf("payload = %q, want %q", pkt[48:], payload)
	}
	if err := <-errc; err != errSendStop {
		t.Errorf("mirrorSFlow returned %v, want the send error", err)
	}
}

// KNOWN GAP: mirror.UDP.SetChecksum is a TODO, so IPv6 mirror frames carry a
// zero UDP checksum, which IPv6 does not allow.
func TestMirrorSFlowIPv6ChecksumKnownGap(t *testing.T) {
	t.Skip("known gap: mirror.UDP.SetChecksum is not implemented")

	sent := make(chan []byte, 1)
	useFakeSender(t, fakeSender{sent: sent, err: errSendStop})

	ch := make(chan SFUDPMsg, 1)
	go mirrorSFlow(net.ParseIP("2001:db8::10"), 6343, ch)
	ch <- SFUDPMsg{raddr: &net.UDPAddr{IP: net.ParseIP("2001:db8::1"), Port: 1}, body: pooledBody([]byte("v6"))}

	if binary.BigEndian.Uint16(recvPacket(t, sent)[46:48]) == 0 {
		t.Error("IPv6 UDP checksum is zero")
	}
}

func TestMirrorSFlowOpenFailure(t *testing.T) {
	old := newRawSender
	newRawSender = func(net.IP) (rawSender, error) { return nil, errors.New("no raw socket") }
	defer func() { newRawSender = old }()

	if err := mirrorSFlow(net.ParseIP("192.0.2.10"), 6343, make(chan SFUDPMsg)); err == nil {
		t.Fatal("expected the open error to be returned")
	}
}

func TestMirrorSFlowDispatcherForwardsToFamilyWorkers(t *testing.T) {
	sent := make(chan []byte, 1)
	useFakeSender(t, fakeSender{sent: sent})

	opts.SFlowMirrorAddr = "192.0.2.10"
	opts.SFlowMirrorWorkers = 1
	opts.SFlowMirrorPort = 6343

	ch := make(chan SFUDPMsg, 1)
	go mirrorSFlowDispatcher(ch)
	ch <- SFUDPMsg{raddr: &net.UDPAddr{IP: net.ParseIP("10.9.9.9"), Port: 1}, body: pooledBody([]byte("x"))}

	// the packet coming out proves the dispatcher set sFlowMirrorEnabled
	// before it forwarded the message
	pkt := recvPacket(t, sent)
	if !net.IP(pkt[16:20]).Equal(net.ParseIP("192.0.2.10")) {
		t.Errorf("mirrored to %v, want 192.0.2.10", net.IP(pkt[16:20]))
	}
	if !sFlowMirrorEnabled {
		t.Error("dispatcher did not enable the sFlow mirror")
	}
	opts.SFlowMirrorAddr = ""
}

func TestMirrorIPFIXIPv4Frame(t *testing.T) {
	sent := make(chan []byte, 1)
	useFakeSender(t, fakeSender{sent: sent, err: errSendStop})

	src := net.ParseIP("10.2.2.2")
	dst := net.ParseIP("192.0.2.20")
	payload := []byte("ipfix-payload")

	ch := make(chan IPFIXUDPMsg, 1)
	errc := make(chan error, 1)
	go func() { errc <- mirrorIPFIX(dst, 4739, ch) }()
	ch <- IPFIXUDPMsg{raddr: &net.UDPAddr{IP: src, Port: 40000}, body: pooledBody(payload)}

	pkt := recvPacket(t, sent)
	if !net.IP(pkt[12:16]).Equal(src) || !net.IP(pkt[16:20]).Equal(dst) {
		t.Errorf("IP addresses = %v -> %v", net.IP(pkt[12:16]), net.IP(pkt[16:20]))
	}
	if got := binary.BigEndian.Uint16(pkt[20:22]); got != 55117 {
		t.Errorf("UDP source port = %d, want 55117", got)
	}
	if got := binary.BigEndian.Uint16(pkt[22:24]); got != 4739 {
		t.Errorf("UDP destination port = %d, want 4739", got)
	}
	if string(pkt[28:]) != string(payload) {
		t.Errorf("payload = %q, want %q", pkt[28:], payload)
	}
	if err := <-errc; err != errSendStop {
		t.Errorf("mirrorIPFIX returned %v, want the send error", err)
	}
}

func TestMirrorIPFIXIPv6Frame(t *testing.T) {
	sent := make(chan []byte, 1)
	useFakeSender(t, fakeSender{sent: sent, err: errSendStop})

	src := net.ParseIP("2001:db8::2")
	dst := net.ParseIP("2001:db8::20")

	ch := make(chan IPFIXUDPMsg, 1)
	errc := make(chan error, 1)
	go func() { errc <- mirrorIPFIX(dst, 4739, ch) }()
	ch <- IPFIXUDPMsg{raddr: &net.UDPAddr{IP: src, Port: 40000}, body: pooledBody([]byte("v6"))}

	pkt := recvPacket(t, sent)
	if pkt[0]>>4 != 6 || pkt[6] != 17 {
		t.Fatalf("expected IPv6/UDP frame, got version %d next header %d", pkt[0]>>4, pkt[6])
	}
	if !net.IP(pkt[24:40]).Equal(dst) {
		t.Errorf("IPv6 destination = %v, want %v", net.IP(pkt[24:40]), dst)
	}
	if err := <-errc; err != errSendStop {
		t.Errorf("mirrorIPFIX returned %v, want the send error", err)
	}
}

func TestMirrorIPFIXDispatcherForwardsToFamilyWorkers(t *testing.T) {
	sent := make(chan []byte, 1)
	useFakeSender(t, fakeSender{sent: sent})

	opts.IPFIXMirrorAddr = "192.0.2.20"
	opts.IPFIXMirrorWorkers = 1
	opts.IPFIXMirrorPort = 4739

	ch := make(chan IPFIXUDPMsg, 1)
	go mirrorIPFIXDispatcher(ch)
	ch <- IPFIXUDPMsg{raddr: &net.UDPAddr{IP: net.ParseIP("10.9.9.9"), Port: 1}, body: pooledBody([]byte("x"))}

	pkt := recvPacket(t, sent)
	if !net.IP(pkt[16:20]).Equal(net.ParseIP("192.0.2.20")) {
		t.Errorf("mirrored to %v, want 192.0.2.20", net.IP(pkt[16:20]))
	}
	if !ipfixMirrorEnabled {
		t.Error("dispatcher did not enable the ipfix mirror")
	}
	opts.IPFIXMirrorAddr = ""
}

func TestMirrorDispatchersIdleWithoutAddress(t *testing.T) {
	// with no mirror address both dispatchers return at once
	opts.SFlowMirrorAddr = ""
	opts.IPFIXMirrorAddr = ""
	mirrorSFlowDispatcher(make(chan SFUDPMsg))
	mirrorIPFIXDispatcher(make(chan IPFIXUDPMsg))
}
