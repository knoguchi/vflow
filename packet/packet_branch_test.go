package packet

import (
	"testing"
)

// ipv4Hdr returns a 20 byte IPv4 header carrying the given protocol.
func ipv4Hdr(proto byte) []byte {
	return []byte{
		0x45, 0x00, 0x00, 0x28, 0x12, 0x34, 0x40, 0x00, 0x40, proto, 0x00, 0x00,
		10, 1, 2, 3,
		192, 168, 0, 9,
	}
}

// ipv6Hdr returns a 40 byte IPv6 header carrying the given next header.
func ipv6Hdr(next byte) []byte {
	src := []byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}
	dst := []byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2}
	h := []byte{0x60, 0x00, 0x00, 0x00, 0x00, 0x00, next, 64}
	h = append(h, src...)
	return append(h, dst...)
}

// ethHdr returns a 14 byte Ethernet header with the given EtherType.
func ethHdr(etherType uint16) []byte {
	return []byte{
		0x00, 0x11, 0x22, 0x33, 0x44, 0x55,
		0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
		byte(etherType >> 8), byte(etherType),
	}
}

func concatBytes(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

var (
	udpPayload  = []byte{0x00, 0x35, 0x9c, 0x40, 0x00, 0x08, 0x00, 0x00}
	tcpPayload  = []byte{0x1f, 0x90, 0xc3, 0x50, 0, 0, 0, 1, 0, 0, 0, 2, 0x50, 0x10, 0x20, 0x00, 0, 0, 0, 0}
	icmpPayload = []byte{8, 0, 0xde, 0xad, 0xbe, 0xef, 0x01, 0x02}
)

func TestDecoderRawAndEthernetStacks(t *testing.T) {
	tests := []struct {
		name     string
		data     []byte
		protocol uint32
		check    func(t *testing.T, p *Packet)
	}{
		{
			name:     "raw IPv4 with UDP",
			data:     concatBytes(ipv4Hdr(IANAProtoUDP), udpPayload),
			protocol: headerProtocolIPv4,
			check: func(t *testing.T, p *Packet) {
				ip := p.L3.(IPv4Header)
				if ip.Src != "10.1.2.3" || ip.Dst != "192.168.0.9" {
					t.Errorf("IPv4 = %s -> %s", ip.Src, ip.Dst)
				}
				udp, ok := p.L4.(UDPHeader)
				if !ok {
					t.Fatalf("L4 = %T, want UDPHeader", p.L4)
				}
				if udp.SrcPort != 53 || udp.DstPort != 40000 {
					t.Errorf("UDP = %d -> %d", udp.SrcPort, udp.DstPort)
				}
			},
		},
		{
			name:     "raw IPv6 with TCP",
			data:     concatBytes(ipv6Hdr(IANAProtoTCP), tcpPayload),
			protocol: headerProtocolIPv6,
			check: func(t *testing.T, p *Packet) {
				ip, ok := p.L3.(IPv6Header)
				if !ok {
					t.Fatalf("L3 = %T, want IPv6Header", p.L3)
				}
				if ip.Src != "2001:db8::1" || ip.Dst != "2001:db8::2" {
					t.Errorf("IPv6 = %s -> %s", ip.Src, ip.Dst)
				}
				if ip.NextHeader != IANAProtoTCP || ip.HopLimit != 64 {
					t.Errorf("next/hop = %d/%d", ip.NextHeader, ip.HopLimit)
				}
				tcp, ok := p.L4.(TCPHeader)
				if !ok {
					t.Fatalf("L4 = %T, want TCPHeader", p.L4)
				}
				if tcp.SrcPort != 8080 || tcp.DstPort != 50000 {
					t.Errorf("TCP = %d -> %d", tcp.SrcPort, tcp.DstPort)
				}
			},
		},
		{
			name:     "raw IPv4 with ICMP",
			data:     concatBytes(ipv4Hdr(IANAProtoICMP), icmpPayload),
			protocol: headerProtocolIPv4,
			check: func(t *testing.T, p *Packet) {
				icmp, ok := p.L4.(ICMP)
				if !ok {
					t.Fatalf("L4 = %T, want ICMP", p.L4)
				}
				if icmp.Type != 8 || icmp.Code != 0 {
					t.Errorf("ICMP type/code = %d/%d, want 8/0", icmp.Type, icmp.Code)
				}
				if len(icmp.RestHeader) != 4 {
					t.Errorf("RestHeader len = %d, want 4", len(icmp.RestHeader))
				}
			},
		},
		{
			name:     "raw IPv6 with ICMPv6",
			data:     concatBytes(ipv6Hdr(IANAProtoIPv6ICMP), []byte{128, 0, 0, 0, 0, 1, 0, 2}),
			protocol: headerProtocolIPv6,
			check: func(t *testing.T, p *Packet) {
				icmp, ok := p.L4.(ICMP)
				if !ok {
					t.Fatalf("L4 = %T, want ICMP", p.L4)
				}
				if icmp.Type != 128 {
					t.Errorf("ICMPv6 type = %d, want 128", icmp.Type)
				}
			},
		},
		{
			name:     "ethernet IPv4 with ICMP",
			data:     concatBytes(ethHdr(EtherTypeIPv4), ipv4Hdr(IANAProtoICMP), icmpPayload),
			protocol: headerProtocolEthernet,
			check: func(t *testing.T, p *Packet) {
				if p.L2.EtherType != EtherTypeIPv4 {
					t.Errorf("EtherType = %#x", p.L2.EtherType)
				}
				if p.L2.SrcMAC != "aa:bb:cc:dd:ee:ff" || p.L2.DstMAC != "00:11:22:33:44:55" {
					t.Errorf("MACs = %s -> %s", p.L2.SrcMAC, p.L2.DstMAC)
				}
				if icmp, ok := p.L4.(ICMP); !ok || icmp.Type != 8 {
					t.Errorf("L4 = %#v, want ICMP type 8", p.L4)
				}
			},
		},
		{
			name:     "ethernet IPv6 with TCP",
			data:     concatBytes(ethHdr(EtherTypeIPv6), ipv6Hdr(IANAProtoTCP), tcpPayload),
			protocol: headerProtocolEthernet,
			check: func(t *testing.T, p *Packet) {
				if _, ok := p.L3.(IPv6Header); !ok {
					t.Fatalf("L3 = %T, want IPv6Header", p.L3)
				}
				if tcp, ok := p.L4.(TCPHeader); !ok || tcp.DstPort != 50000 {
					t.Errorf("L4 = %#v, want TCP to 50000", p.L4)
				}
			},
		},
		{
			name: "ethernet VLAN tagged IPv4 with UDP",
			data: concatBytes(
				// dst, src, 802.1Q TPID, TCI (VLAN 100), inner EtherType IPv4
				[]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff},
				[]byte{0x81, 0x00, 0x00, 0x64, 0x08, 0x00},
				ipv4Hdr(IANAProtoUDP), udpPayload),
			protocol: headerProtocolEthernet,
			check: func(t *testing.T, p *Packet) {
				if p.L2.Vlan != 100 {
					t.Errorf("Vlan = %d, want 100", p.L2.Vlan)
				}
				if p.L2.EtherType != EtherTypeIPv4 {
					t.Errorf("inner EtherType = %#x, want IPv4", p.L2.EtherType)
				}
				if p.L2.SrcMAC != "aa:bb:cc:dd:ee:ff" || p.L2.DstMAC != "00:11:22:33:44:55" {
					t.Errorf("MACs = %s -> %s", p.L2.SrcMAC, p.L2.DstMAC)
				}
				if _, ok := p.L4.(UDPHeader); !ok {
					t.Errorf("L4 = %T, want UDPHeader", p.L4)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewPacket()
			got, err := p.Decoder(tt.data, tt.protocol)
			if err != nil {
				t.Fatal("unexpected error", err)
			}
			if got != &p {
				t.Error("Decoder should return the receiver packet")
			}
			tt.check(t, got)
		})
	}
}

func TestDecoderErrors(t *testing.T) {
	tests := []struct {
		name     string
		data     []byte
		protocol uint32
		wantMsg  string
	}{
		{
			name:     "unknown header protocol",
			data:     ipv4Hdr(IANAProtoUDP),
			protocol: 99,
			wantMsg:  "unknown header protocol",
		},
		{
			name:     "ethernet header too short",
			data:     ethHdr(EtherTypeIPv4)[:10],
			protocol: headerProtocolEthernet,
			wantMsg:  "the ethernet header is too small",
		},
		{
			name:     "ethernet with unsupported ethertype",
			data:     concatBytes(ethHdr(EtherTypeARP), make([]byte, 28)),
			protocol: headerProtocolEthernet,
			wantMsg:  "unknown ether type",
		},
		{
			name:     "raw IPv4 header too short",
			data:     ipv4Hdr(IANAProtoUDP)[:10],
			protocol: headerProtocolIPv4,
			wantMsg:  "short ipv4 header length",
		},
		{
			name:     "raw IPv6 header too short",
			data:     ipv6Hdr(IANAProtoUDP)[:20],
			protocol: headerProtocolIPv6,
			wantMsg:  "short ipv6 header length",
		},
		{
			name:     "ethernet IPv4 header too short",
			data:     concatBytes(ethHdr(EtherTypeIPv4), ipv4Hdr(IANAProtoUDP)[:12]),
			protocol: headerProtocolEthernet,
			wantMsg:  "short ipv4 header length",
		},
		{
			name:     "ethernet IPv6 header too short",
			data:     concatBytes(ethHdr(EtherTypeIPv6), ipv6Hdr(IANAProtoUDP)[:12]),
			protocol: headerProtocolEthernet,
			wantMsg:  "short ipv6 header length",
		},
		{
			name:     "TCP header too short",
			data:     concatBytes(ipv4Hdr(IANAProtoTCP), tcpPayload[:10]),
			protocol: headerProtocolIPv4,
			wantMsg:  "short TCP header length",
		},
		{
			name:     "UDP header too short",
			data:     concatBytes(ipv4Hdr(IANAProtoUDP), udpPayload[:4]),
			protocol: headerProtocolIPv4,
			wantMsg:  "short UDP header length",
		},
		{
			name:     "ICMP header too short",
			data:     concatBytes(ipv4Hdr(IANAProtoICMP), icmpPayload[:4]),
			protocol: headerProtocolIPv4,
			wantMsg:  "ICMP header length is too short",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewPacket()
			_, err := p.Decoder(tt.data, tt.protocol)
			if err == nil {
				t.Fatal("expected error")
			}
			if err.Error() != tt.wantMsg {
				t.Errorf("error = %q, want %q", err, tt.wantMsg)
			}
		})
	}
}

func TestDecodeNextLayerUnknownL3(t *testing.T) {
	p := NewPacket()
	p.data = udpPayload
	if err := p.decodeNextLayer(); err == nil || err.Error() != "unknown network layer protocol" {
		t.Errorf("error = %v, want unknown network layer protocol", err)
	}
}

func TestDecodeIPv6HeaderFields(t *testing.T) {
	// version 6, traffic class 0xab, flow label 0x12345, payload 16,
	// next header TCP, hop limit 255
	data := []byte{0x6a, 0xb1, 0x23, 0x45, 0x00, 0x10, 0x06, 0xff}
	data = append(data, make([]byte, 36)...)

	p := NewPacket()
	p.data = data
	if err := p.decodeIPv6Header(); err != nil {
		t.Fatal("unexpected error", err)
	}

	ip, ok := p.L3.(IPv6Header)
	if !ok {
		t.Fatalf("L3 = %T, want IPv6Header", p.L3)
	}
	if ip.Version != 6 {
		t.Errorf("Version = %d, want 6", ip.Version)
	}
	if ip.TrafficClass != 0xab {
		t.Errorf("TrafficClass = %#x, want 0xab", ip.TrafficClass)
	}
	if ip.FlowLabel != 0x12345 {
		t.Errorf("FlowLabel = %#x, want 0x12345", ip.FlowLabel)
	}
	if ip.PayloadLen != 16 {
		t.Errorf("PayloadLen = %d, want 16", ip.PayloadLen)
	}
	if ip.NextHeader != 6 {
		t.Errorf("NextHeader = %d, want 6", ip.NextHeader)
	}
	if ip.HopLimit != 255 {
		t.Errorf("HopLimit = %d, want 255", ip.HopLimit)
	}
	if len(p.data) != 4 {
		t.Errorf("remaining data = %d bytes, want 4", len(p.data))
	}
}

func TestDecodeICMPFields(t *testing.T) {
	icmp, err := decodeICMP([]byte{3, 1, 0xbe, 0xef, 9, 8})
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if icmp.Type != 3 || icmp.Code != 1 {
		t.Errorf("type/code = %d/%d, want 3/1", icmp.Type, icmp.Code)
	}
	if got := icmp.RestHeader; len(got) != 2 || got[0] != 9 || got[1] != 8 {
		t.Errorf("RestHeader = %v, want [9 8]", got)
	}
}

// Unknown IP protocols (here GRE, 47) decode with OtherTransportLayer instead of an error.
func TestUnknownTransportLayerIsOther(t *testing.T) {
	p := NewPacket()
	if _, err := p.Decoder(concatBytes(ipv4Hdr(47), make([]byte, 8)), headerProtocolIPv4); err != nil {
		t.Fatal("unexpected error", err)
	}
	if _, ok := p.L4.(OtherTransportLayer); !ok {
		t.Errorf("L4 = %T, want OtherTransportLayer", p.L4)
	}
}
