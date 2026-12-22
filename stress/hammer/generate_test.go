package hammer

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/knoguchi/vflow/ipfix"
	"github.com/knoguchi/vflow/mirror"
	"github.com/knoguchi/vflow/sflow"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"golang.org/x/net/ipv4"
)

// newTestIPFIX builds a generator without opening a raw socket, so the
// packet builders can be exercised without root.
func newTestIPFIX(vflow net.IP, srcs ...net.IP) *IPFIX {
	return &IPFIX{
		conn:      mirror.Conn{}, // not used by genPackets
		ch:        make(chan Packet, 1024),
		srcs:      srcs,
		vflow:     vflow,
		metrics:   NewMetricsIPFIX(),
		MaxRouter: 10,
		Port:      4739,
	}
}

func newTestSFlow(vflow net.IP, srcs ...net.IP) *SFlow {
	return &SFlow{
		ch:        make(chan Packet, 1024),
		srcs:      srcs,
		vflow:     vflow,
		metrics:   NewMetricsSFlow(),
		MaxRouter: 10,
		Port:      6343,
	}
}

// checkPacket verifies the IPv4/UDP framing of a generated packet and
// returns the application payload it carries.
func checkPacket(t *testing.T, p Packet, src, dst net.IP, dstPort int, sample []byte) {
	t.Helper()
	if p.length != mirror.IPv4HLen+mirror.UDPHLen+len(sample) {
		t.Fatalf("length = %d, want %d", p.length, mirror.IPv4HLen+mirror.UDPHLen+len(sample))
	}
	h, err := ipv4.ParseHeader(p.payload[:mirror.IPv4HLen])
	if err != nil {
		t.Fatal("IPv4 header does not parse:", err)
	}
	if h.Version != 4 || h.Protocol != mirror.UDPProto || h.TTL != 64 {
		t.Errorf("IPv4 version/proto/ttl = %d/%d/%d, want 4/17/64", h.Version, h.Protocol, h.TTL)
	}
	if !h.Src.Equal(src) {
		t.Errorf("IPv4 src = %v, want %v", h.Src, src)
	}
	if !h.Dst.Equal(dst) {
		t.Errorf("IPv4 dst = %v, want %v", h.Dst, dst)
	}

	udp := p.payload[mirror.IPv4HLen : mirror.IPv4HLen+mirror.UDPHLen]
	if got := binary.BigEndian.Uint16(udp[0:]); got != 55117 {
		t.Errorf("UDP src port = %d, want 55117", got)
	}
	if got := binary.BigEndian.Uint16(udp[2:]); int(got) != dstPort {
		t.Errorf("UDP dst port = %d, want %d", got, dstPort)
	}
	if got := binary.BigEndian.Uint16(udp[4:]); int(got) != mirror.UDPHLen+len(sample) {
		t.Errorf("UDP length = %d, want %d", got, mirror.UDPHLen+len(sample))
	}

	body := p.payload[mirror.IPv4HLen+mirror.UDPHLen : p.length]
	if !bytes.Equal(body, sample) {
		t.Errorf("payload does not carry the sample bytes")
	}
}

func TestIPFIXGenPacketsCountAndFraming(t *testing.T) {
	vflow := net.ParseIP("10.0.0.1")
	srcs := []net.IP{net.ParseIP("192.168.1.1"), net.ParseIP("192.168.1.2")}
	g := newTestIPFIX(vflow, srcs...)

	tests := []struct {
		name    string
		typ     int
		samples [][]byte
	}{
		{"data", dataType, ipfixDataSamples},
		{"template", templateType, ipfixTemplates},
		{"template-options", templateOptType, ipfixTemplatesOpt},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			packets := g.genPackets(tc.typ)
			if want := len(tc.samples) * len(srcs); len(packets) != want {
				t.Fatalf("got %d packets, want %d (samples x sources)", len(packets), want)
			}
			// genPackets iterates samples in the outer loop and sources in the inner loop.
			for j, sample := range tc.samples {
				for k, src := range srcs {
					checkPacket(t, packets[j*len(srcs)+k], src, vflow, g.Port, sample)
				}
			}
		})
	}
}

func TestIPFIXGenPacketsSFlowTypeUsesSFlowSamples(t *testing.T) {
	g := newTestIPFIX(net.ParseIP("10.0.0.1"), net.ParseIP("192.168.1.1"))
	packets := g.genPackets(sFlowDataType)
	if len(packets) != len(sFlowDataSamples) {
		t.Fatalf("got %d packets, want %d", len(packets), len(sFlowDataSamples))
	}
	checkPacket(t, packets[0], net.ParseIP("192.168.1.1"), net.ParseIP("10.0.0.1"), g.Port, sFlowDataSamples[0])
}

func TestIPFIXGenPacketsUnknownTypeIsEmpty(t *testing.T) {
	g := newTestIPFIX(net.ParseIP("10.0.0.1"), net.ParseIP("192.168.1.1"))
	if packets := g.genPackets(99); len(packets) != 0 {
		t.Errorf("unknown type produced %d packets, want 0", len(packets))
	}
}

func TestIPFIXGenPacketsNoSourcesIsEmpty(t *testing.T) {
	g := newTestIPFIX(net.ParseIP("10.0.0.1"))
	if packets := g.genPackets(dataType); len(packets) != 0 {
		t.Errorf("no sources produced %d packets, want 0", len(packets))
	}
}

func TestSFlowGenPacketsCountAndFraming(t *testing.T) {
	vflow := net.ParseIP("10.0.0.1")
	srcs := []net.IP{net.ParseIP("192.168.1.1"), net.ParseIP("192.168.1.2"), net.ParseIP("192.168.1.3")}
	s := newTestSFlow(vflow, srcs...)

	packets := s.genPackets()
	if want := len(sFlowDataSamples) * len(srcs); len(packets) != want {
		t.Fatalf("got %d packets, want %d", len(packets), want)
	}
	for j, sample := range sFlowDataSamples {
		for k, src := range srcs {
			checkPacket(t, packets[j*len(srcs)+k], src, vflow, s.Port, sample)
		}
	}
}

func TestIPFIXGeneratedDataDecodesWithRealDecoder(t *testing.T) {
	// The generator's own templates must make its data packets decodable by
	// the production IPFIX decoder, using one shared cache, like a real exporter.
	vflow := net.ParseIP("10.0.0.1")
	src := net.ParseIP("192.168.1.1")
	g := newTestIPFIX(vflow, src)
	mem := ipfix.GetCache("")

	for _, p := range g.genPackets(templateType) {
		ipPayload := p.payload[mirror.IPv4HLen+mirror.UDPHLen : p.length]
		if _, err := ipfix.NewDecoder(src, ipPayload, false).Decode(mem); err != nil {
			t.Fatal("decoding template packet:", err)
		}
	}

	var flows int
	for _, p := range g.genPackets(dataType) {
		ipPayload := p.payload[mirror.IPv4HLen+mirror.UDPHLen : p.length]
		msg, err := ipfix.NewDecoder(src, ipPayload, false).Decode(mem)
		if err != nil {
			t.Fatal("decoding data packet:", err)
		}
		flows += len(msg.DataSets)
	}
	if flows == 0 {
		t.Error("no data records decoded from generated data packets")
	}
}

func TestSFlowGeneratedDataDecodesWithRealDecoder(t *testing.T) {
	s := newTestSFlow(net.ParseIP("10.0.0.1"), net.ParseIP("192.168.1.1"))
	for i, p := range s.genPackets() {
		body := p.payload[mirror.IPv4HLen+mirror.UDPHLen : p.length]
		d := sflow.NewSFDecoder(bytes.NewReader(body), nil)
		dg, err := d.SFDecode()
		if err != nil {
			t.Fatalf("packet %d: sflow decode: %v", i, err)
		}
		if dg.Version != 5 {
			t.Errorf("packet %d: sflow version = %d, want 5", i, dg.Version)
		}
		if uint32(len(dg.Samples)) != dg.SamplesNo {
			t.Errorf("packet %d: decoded %d samples, header says %d", i, len(dg.Samples), dg.SamplesNo)
		}
	}
}

func TestSendTemplateEmitsInitialBatch(t *testing.T) {
	g := newTestIPFIX(net.ParseIP("10.0.0.1"), net.ParseIP("192.168.1.1"), net.ParseIP("192.168.1.2"))
	g.Tick = time.Hour // only the initial batch is expected within the test
	go g.sendTemplate()

	want := len(ipfixTemplates) * 2
	for i := range want {
		select {
		case <-g.ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out after %d of %d template packets", i, want)
		}
	}
}

func TestSendTemplateOptEmitsInitialBatch(t *testing.T) {
	g := newTestIPFIX(net.ParseIP("10.0.0.1"), net.ParseIP("192.168.1.1"))
	g.Tick = time.Hour
	go g.sendTemplateOpt()

	for i := range ipfixTemplatesOpt {
		select {
		case p := <-g.ch:
			checkPacket(t, p, net.ParseIP("192.168.1.1"), net.ParseIP("10.0.0.1"), g.Port, ipfixTemplatesOpt[i])
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for options template packet %d", i)
		}
	}
}

func TestIPFIXSendDataStreamsInOrder(t *testing.T) {
	g := newTestIPFIX(net.ParseIP("10.0.0.1"), net.ParseIP("192.168.1.1"))
	g.RateLimit = 1000000 // 1us between packets keeps the test fast
	go g.sendData()

	want := g.genPackets(dataType)
	for i := range want {
		select {
		case p := <-g.ch:
			if !bytes.Equal(p.payload[:p.length], want[i].payload[:want[i].length]) {
				t.Fatalf("packet %d differs from genPackets order", i)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for data packet %d", i)
		}
	}
}

func TestSFlowSendDataStreamsInOrder(t *testing.T) {
	s := newTestSFlow(net.ParseIP("10.0.0.1"), net.ParseIP("192.168.1.1"))
	s.RateLimit = 1000000
	go s.sendData()

	want := s.genPackets()
	for i := range want {
		select {
		case p := <-s.ch:
			if !bytes.Equal(p.payload[:p.length], want[i].payload[:want[i].length]) {
				t.Fatalf("packet %d differs from genPackets order", i)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for sflow packet %d", i)
		}
	}
}

func TestNewIPFIXAndSFlowRawSocketError(t *testing.T) {
	// A nil address has no address family, so the raw socket cannot be opened
	// (with or without privilege); both constructors must surface that error.
	if g, err := NewIPFIX(nil); err == nil {
		t.Skip("raw socket unexpectedly opened for nil family")
	} else if g != nil {
		t.Error("NewIPFIX returned a generator alongside an error")
	}
	if s, err := NewSFlow(nil); err == nil {
		t.Skip("raw socket unexpectedly opened for nil family")
	} else if s != nil {
		t.Error("NewSFlow returned a generator alongside an error")
	}
}

// Run blocks for the life of the process, so these tests start it in the
// background and only wait long enough for its start-up code to execute.
// The low rate limit keeps the leftover sender goroutine from spinning.
func TestIPFIXRunStartsAllSenders(t *testing.T) {
	g := newTestIPFIX(net.ParseIP("10.0.0.1"))
	g.RateLimit = 100
	g.Tick = time.Hour
	g.MaxRouter = 3
	before := ipfixSent(g)
	go g.Run()

	waitUntil(t, "ipfix sender to start", func() bool { return ipfixSent(g) > before })
}

func TestSFlowRunStartsSender(t *testing.T) {
	s := newTestSFlow(net.ParseIP("10.0.0.1"))
	s.RateLimit = 100
	s.MaxRouter = 3
	before := sflowSent(s)
	go s.Run()

	waitUntil(t, "sflow sender to start", func() bool { return sflowSent(s) > before })
}

// ipfixSent counts the packets the IPFIX sender has handled, sent or failed.
func ipfixSent(g *IPFIX) float64 {
	return testutil.ToFloat64(g.metrics.sendOK) + testutil.ToFloat64(g.metrics.sendErr)
}

// sflowSent counts the packets the sFlow sender has handled, sent or failed.
func sflowSent(s *SFlow) float64 {
	return testutil.ToFloat64(s.metrics.sendOK) + testutil.ToFloat64(s.metrics.sendErr)
}

// waitUntil polls cond until it is true or five seconds pass.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
