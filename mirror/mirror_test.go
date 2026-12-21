//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    mirror_test.go
//: details: provides support for automated testing of mirror methods
//: author:  Mehrdad Arshad Rad
//: date:    02/01/2017
//:
//: Licensed under the Apache License, Version 2.0 (the "License");
//: you may not use this file except in compliance with the License.
//: You may obtain a copy of the License at
//:
//:     http://www.apache.org/licenses/LICENSE-2.0
//:
//: Unless required by applicable law or agreed to in writing, software
//: distributed under the License is distributed on an "AS IS" BASIS,
//: WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//: See the License for the specific language governing permissions and
//: limitations under the License.
//: ----------------------------------------------------------------------------

package mirror

import (
	"encoding/binary"
	"net"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

func TestNewRawConn(t *testing.T) {
	ip := net.ParseIP("127.0.0.1")
	c, err := NewRawConn(ip)
	if err != nil {
		if strings.Contains(err.Error(), "not permitted") {
			t.Skip("raw sockets not permitted:", err)
		}
		t.Error("unexpected error", err)
	}
	if c.family != syscall.AF_INET {
		t.Error("expected family# 2, got", c.family)
	}
}

func TestNewRawConnIPv6(t *testing.T) {
	ip := net.ParseIP("2001:0db8:0000:0000:0000:ff00:0042:8329")
	c, err := NewRawConn(ip)
	if err != nil {
		if strings.Contains(err.Error(), "not permitted") {
			t.Skip("raw sockets not permitted:", err)
		}
		t.Error("unexpected error", err)
	}
	if c.family != syscall.AF_INET6 {
		t.Error("expected family# 10, got", c.family)
	}
}

func TestIPv4Header(t *testing.T) {
	ipv4RawHeader := NewIPv4HeaderTpl(17)
	b := ipv4RawHeader.Marshal()
	h, err := ipv4.ParseHeader(b)
	if err != nil {
		t.Error("unexpected error", err)
	}
	if h.Version != 4 {
		t.Error("expect version: 4, got", h.Version)
	}
	if h.Protocol != 17 {
		t.Error("expect protocol: 17, got", h.Protocol)
	}
	if h.TTL != 64 {
		t.Error("expect TTL: 64, got", h.TTL)
	}
	if h.Len != 20 {
		t.Error("expect Len: 20, got", h.Len)
	}
	if h.Checksum != 0 {
		t.Error("expect Checksum: 0, got", h.Checksum)
	}
}

func TestIPv6Header(t *testing.T) {
	ipv6RawHeader := NewIPv6HeaderTpl(17)
	b := ipv6RawHeader.Marshal()
	h, err := ipv6.ParseHeader(b)
	if err != nil {
		t.Error("unexpected error", err)
	}
	if h.Version != 6 {
		t.Error("expect version: 4, got", h.Version)
	}
	if h.NextHeader != 17 {
		t.Error("expect protocol: 17, got", h.NextHeader)
	}
	if h.HopLimit != 64 {
		t.Error("expect TTL: 64, got", h.HopLimit)
	}
}

func TestSetAddrs(t *testing.T) {
	src := net.ParseIP("10.11.12.13")
	dst := net.ParseIP("192.17.11.1")
	ipv4RawHeader := NewIPv4HeaderTpl(17)
	b := ipv4RawHeader.Marshal()
	ipv4RawHeader.SetAddrs(b, src, dst)
	h, err := ipv4.ParseHeader(b)
	if err != nil {
		t.Error("unexpected error", err)
	}

	if h.Src.String() != "10.11.12.13" {
		t.Error("expect src 10.11.12.13, got", h.Src.String())
	}
	if h.Dst.String() != "192.17.11.1" {
		t.Error("expect dst 192.17.11.1, got", h.Src.String())
	}
}

func TestSetLen(t *testing.T) {
	ipv4RawHeader := NewIPv4HeaderTpl(17)
	b := ipv4RawHeader.Marshal()
	ipv4RawHeader.SetLen(b, 15)
	h, err := ipv4.ParseHeader(b)
	if err != nil {
		t.Error("unexpected error", err)
	}

	if h.TotalLen != 35 {
		t.Error("expect total len 35, got", h.TotalLen)
	}
}

func TestIPv6SetLen(t *testing.T) {
	// RFC 8200: the payload length is the bytes after the 40-byte header.
	ip := NewIPv6HeaderTpl(UDPProto)
	b := ip.Marshal()
	ip.SetLen(b, 15)
	h, err := ipv6.ParseHeader(b)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if h.PayloadLen != 15 {
		t.Errorf("expect payload length 15, got %d", h.PayloadLen)
	}
}

func TestIPv6SetAddrs(t *testing.T) {
	src := net.ParseIP("2001:db8::1")
	dst := net.ParseIP("2001:db8::2")
	ip := NewIPv6HeaderTpl(UDPProto)
	b := ip.Marshal()
	ip.SetAddrs(b, src, dst)
	h, err := ipv6.ParseHeader(b)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if h.Src.String() != "2001:db8::1" {
		t.Errorf("expect src 2001:db8::1, got %s", h.Src)
	}
	if h.Dst.String() != "2001:db8::2" {
		t.Errorf("expect dst 2001:db8::2, got %s", h.Dst)
	}
}

func TestIPv4MarshalFields(t *testing.T) {
	ip := IPv4{Version: 4, IHL: 5, TOS: 0x10, Length: 1234, TTL: 7, Protocol: 6}
	b := ip.Marshal()
	if len(b) != IPv4HLen {
		t.Fatalf("expect %d bytes, got %d", IPv4HLen, len(b))
	}
	if b[0] != 0x45 {
		t.Errorf("expect version/IHL byte 0x45, got %#x", b[0])
	}
	if b[1] != 0x10 {
		t.Errorf("expect TOS 0x10, got %#x", b[1])
	}
	if got := binary.BigEndian.Uint16(b[2:]); got != 1234 {
		t.Errorf("expect total length 1234, got %d", got)
	}
	if b[8] != 7 || b[9] != 6 {
		t.Errorf("expect TTL 7 and protocol 6, got %d and %d", b[8], b[9])
	}
	if b[6] != 0 || b[7] != 0 {
		t.Errorf("expect flags/fragment offset zero, got %#x %#x", b[6], b[7])
	}
}

func TestIPv6MarshalFields(t *testing.T) {
	ip := IPv6{Version: 6, TrafficClass: 0xab, FlowLabel: 0x12345, PayloadLength: 99, NextHeader: 17, HopLimit: 9}
	b := ip.Marshal()
	if len(b) != IPv6HLen {
		t.Fatalf("expect %d bytes, got %d", IPv6HLen, len(b))
	}
	h, err := ipv6.ParseHeader(b)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if h.TrafficClass != 0xab {
		t.Errorf("expect traffic class 0xab, got %#x", h.TrafficClass)
	}
	if h.FlowLabel != 0x12345 {
		t.Errorf("expect flow label 0x12345, got %#x", h.FlowLabel)
	}
	if h.NextHeader != 17 || h.HopLimit != 9 {
		t.Errorf("expect next header 17 and hop limit 9, got %d and %d", h.NextHeader, h.HopLimit)
	}
}

func TestUDPMarshal(t *testing.T) {
	u := &UDP{SrcPort: 4739, DstPort: 2055, Length: 100, Checksum: 0xbeef}
	b := u.Marshal()
	if len(b) != UDPHLen {
		t.Fatalf("expect %d bytes, got %d", UDPHLen, len(b))
	}
	if got := binary.BigEndian.Uint16(b[0:]); got != 4739 {
		t.Errorf("expect src port 4739, got %d", got)
	}
	if got := binary.BigEndian.Uint16(b[2:]); got != 2055 {
		t.Errorf("expect dst port 2055, got %d", got)
	}
	if got := binary.BigEndian.Uint16(b[4:]); got != UDPHLen+100 {
		t.Errorf("expect length %d, got %d", UDPHLen+100, got)
	}
	if got := binary.BigEndian.Uint16(b[6:]); got != 0xbeef {
		t.Errorf("expect checksum 0xbeef, got %#x", got)
	}
}

func TestUDPSetLen(t *testing.T) {
	u := &UDP{}
	b := make([]byte, UDPHLen)
	u.SetLen(b, 42)
	if got := binary.BigEndian.Uint16(b[4:]); got != UDPHLen+42 {
		t.Errorf("expect length %d, got %d", UDPHLen+42, got)
	}
}

// onesComplementSum folds b (with an optional pseudo-header prefix) as RFC 1071 does.
func onesComplementSum(parts ...[]byte) uint16 {
	var sum uint32
	for _, b := range parts {
		for i := 0; i+1 < len(b); i += 2 {
			sum += uint32(b[i])<<8 | uint32(b[i+1])
		}
		if len(b)%2 == 1 {
			sum += uint32(b[len(b)-1]) << 8
		}
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return uint16(sum)
}

// A correct UDP checksum makes the one's-complement sum over the pseudo-header
// and segment (checksum included) equal 0xffff.
func TestUDPSetChecksumVerifies(t *testing.T) {
	src := net.ParseIP("2001:db8::1")
	dst := net.ParseIP("2001:db8::2")
	segment := append(make([]byte, UDPHLen), []byte("odd-length-payload!")...)
	binary.BigEndian.PutUint16(segment[0:], 5000)
	binary.BigEndian.PutUint16(segment[2:], 6343)
	binary.BigEndian.PutUint16(segment[4:], uint16(len(segment)))

	u := &UDP{SrcPort: 5000, DstPort: 6343}
	u.SetChecksum(src, dst, segment)

	pseudo := make([]byte, 40)
	copy(pseudo[0:16], src.To16())
	copy(pseudo[16:32], dst.To16())
	binary.BigEndian.PutUint32(pseudo[32:], uint32(len(segment)))
	pseudo[39] = UDPProto

	if got := onesComplementSum(pseudo, segment); got != 0xffff {
		t.Errorf("checksum does not verify: folded sum = %#x, want 0xffff", got)
	}
	if u.Checksum == 0 {
		t.Error("Checksum field is zero")
	}
	if binary.BigEndian.Uint16(segment[6:]) != uint16(u.Checksum) {
		t.Error("segment checksum and Checksum field differ")
	}
}

func TestConnSendCloseInvalidFD(t *testing.T) {
	// fd -1 never refers to an open socket, so these exercise the error
	// paths without needing raw-socket privilege.
	c := Conn{fd: -1, raddr: &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}}
	if err := c.Send([]byte{1, 2, 3}); err == nil {
		t.Error("expected error sending on invalid fd")
	}
	if err := c.Close(nil); err == nil {
		t.Error("expected error closing invalid fd")
	}
}

func TestNewRawConnUnsupportedFamily(t *testing.T) {
	// nil IP is neither IPv4 nor IPv6: family stays 0 and socket() must fail.
	c, err := NewRawConn(nil)
	if err == nil {
		c.Close(nil)
		t.Skip("socket(0, SOCK_RAW, IPPROTO_RAW) unexpectedly succeeded on this host")
	}
}

func TestNewRawConnSendLoopback(t *testing.T) {
	c, err := NewRawConn(net.ParseIP("127.0.0.1"))
	if err != nil {
		t.Skip("raw sockets unavailable:", err)
	}
	defer c.Close(nil)
	// A raw IPPROTO_RAW socket requires a full IP header; send one built by the template.
	ip := NewIPv4HeaderTpl(UDPProto)
	b := append(ip.Marshal(), make([]byte, UDPHLen)...)
	ip.SetLen(b, UDPHLen)
	if err := c.Send(b); err != nil {
		t.Skip("raw send not permitted:", err)
	}
}
