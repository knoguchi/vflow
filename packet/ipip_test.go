package packet

import "testing"

// innerIPv4 builds a 20-byte inner IPv4 header with the given protocol and source/destination.
func innerIPv4(proto byte) []byte {
	return []byte{
		0x45, 0x00, 0x00, 0x1c, 0x00, 0x01, 0x00, 0x00, 0x40, proto, 0x00, 0x00,
		192, 0, 2, 1,
		198, 51, 100, 7,
	}
}

func TestIPIPInnerUDPPorts(t *testing.T) {
	inner := append(innerIPv4(IANAProtoUDP), 0x04, 0xd2, 0x00, 0x35, 0x00, 0x08, 0x00, 0x00)
	p := NewPacket()
	if _, err := p.Decoder(concatBytes(ipv4Hdr(IANAProtoIPIP), inner), headerProtocolIPv4); err != nil {
		t.Fatal("unexpected error", err)
	}
	h, ok := p.L4.(IPIPHeader)
	if !ok {
		t.Fatalf("L4 = %T, want IPIPHeader", p.L4)
	}
	if h.InnerSrc != "192.0.2.1" || h.InnerDst != "198.51.100.7" {
		t.Errorf("inner addresses = %s -> %s", h.InnerSrc, h.InnerDst)
	}
	if h.InnerProtocol != IANAProtoUDP || h.SrcPort != 1234 || h.DstPort != 53 {
		t.Errorf("inner proto/ports = %d %d->%d", h.InnerProtocol, h.SrcPort, h.DstPort)
	}
	if len(p.data) != 8 {
		t.Errorf("data left after inner header = %d bytes, want 8 (UDP header)", len(p.data))
	}
}

func TestIPIPInnerICMPHasNoPorts(t *testing.T) {
	inner := append(innerIPv4(IANAProtoICMP), 0x08, 0x00, 0x00, 0x00)
	p := NewPacket()
	if _, err := p.Decoder(concatBytes(ipv4Hdr(IANAProtoIPIP), inner), headerProtocolIPv4); err != nil {
		t.Fatal("unexpected error", err)
	}
	h := p.L4.(IPIPHeader)
	if h.InnerProtocol != IANAProtoICMP || h.SrcPort != 0 || h.DstPort != 0 {
		t.Errorf("ICMP inner: proto %d ports %d->%d, want no ports", h.InnerProtocol, h.SrcPort, h.DstPort)
	}
}

func TestIPIPInnerTCPTruncatedBeforePorts(t *testing.T) {
	p := NewPacket()
	if _, err := p.Decoder(concatBytes(ipv4Hdr(IANAProtoIPIP), innerIPv4(IANAProtoTCP)), headerProtocolIPv4); err != nil {
		t.Fatal("unexpected error", err)
	}
	h := p.L4.(IPIPHeader)
	if h.SrcPort != 0 || h.DstPort != 0 {
		t.Errorf("ports = %d->%d, want 0 when the inner header has no transport bytes", h.SrcPort, h.DstPort)
	}
}

func TestIPIPShortInnerHeader(t *testing.T) {
	p := NewPacket()
	_, err := p.Decoder(concatBytes(ipv4Hdr(IANAProtoIPIP), []byte{0x45, 0x00}), headerProtocolIPv4)
	if err != errShortIPIPHeaderLength {
		t.Errorf("error = %v, want %v", err, errShortIPIPHeaderLength)
	}
}

// A noninitial IPv4 fragment carries fragment data, not a transport header,
// so the bytes after the inner header must not be read as ports.
func TestIPIPNoninitialFragmentHasNoPorts(t *testing.T) {
	inner := innerIPv4(IANAProtoUDP)
	inner[6], inner[7] = 0x00, 0x10 // fragment offset 16 (non-zero)
	inner = append(inner, 0x04, 0xd2, 0x00, 0x35, 0x00, 0x08, 0x00, 0x00)
	p := NewPacket()
	if _, err := p.Decoder(concatBytes(ipv4Hdr(IANAProtoIPIP), inner), headerProtocolIPv4); err != nil {
		t.Fatal("unexpected error", err)
	}
	h, ok := p.L4.(IPIPHeader)
	if !ok {
		t.Fatalf("L4 = %T, want IPIPHeader", p.L4)
	}
	if h.InnerFragOff != 16 {
		t.Errorf("InnerFragOff = %d, want 16", h.InnerFragOff)
	}
	if h.SrcPort != 0 || h.DstPort != 0 {
		t.Errorf("ports = %d->%d, want none for a noninitial fragment", h.SrcPort, h.DstPort)
	}
}
