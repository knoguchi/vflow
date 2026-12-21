//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    ipv6.go
//: details: mirror ipv6 handler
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
)

// IPv6 holds the IPv6 header fields that the mirror sets.
type IPv6 struct {
	Version       uint8
	TrafficClass  uint8
	FlowLabel     uint32
	PayloadLength uint16
	NextHeader    uint8
	HopLimit      uint8
}

// NewIPv6HeaderTpl returns an IPv6 header template for the upper-layer protocol
// proto.
func NewIPv6HeaderTpl(proto int) IPv6 {
	return IPv6{
		Version:      6,
		TrafficClass: 0,
		FlowLabel:    0,
		NextHeader:   uint8(proto),
		HopLimit:     64,
	}
}

// Marshal encodes the 40-byte IPv6 header.
func (ip IPv6) Marshal() []byte {
	b := make([]byte, IPv6HLen)
	b[0] = byte((ip.Version << 4) | (ip.TrafficClass >> 4))
	b[1] = byte((ip.TrafficClass << 4) | uint8(ip.FlowLabel>>16))
	binary.BigEndian.PutUint16(b[2:], uint16(ip.FlowLabel))
	b[6] = byte(ip.NextHeader)
	b[7] = byte(ip.HopLimit)

	return b
}

// SetLen sets the IPv6 payload length: the bytes after the 40-byte header (RFC 8200 section 3)
func (ip IPv6) SetLen(b []byte, n int) {
	binary.BigEndian.PutUint16(b[4:], uint16(n))
}

// SetAddrs writes the source and destination addresses into the IPv6 header in
// b.
func (ip IPv6) SetAddrs(b []byte, src, dst net.IP) {
	copy(b[8:], src)
	copy(b[24:], dst)
}
