//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    udp.go
//: details: mirror udp handler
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

// UDP holds the UDP header fields that the mirror sets.
type UDP struct {
	SrcPort  int
	DstPort  int
	Length   int
	Checksum int
}

// Marshal encodes the UDP header.
func (u *UDP) Marshal() []byte {
	b := make([]byte, UDPHLen)

	binary.BigEndian.PutUint16(b[0:], uint16(u.SrcPort))
	binary.BigEndian.PutUint16(b[2:], uint16(u.DstPort))
	binary.BigEndian.PutUint16(b[4:], uint16(UDPHLen+u.Length))
	binary.BigEndian.PutUint16(b[6:], uint16(u.Checksum))

	return b
}

// SetLen sets the payload length
func (u *UDP) SetLen(b []byte, n int) {
	binary.BigEndian.PutUint16(b[4:], uint16(UDPHLen+n))
}

// SetChecksum computes the UDP checksum over the IPv6 pseudo-header, the UDP
// header and payload in segment (segment starts with the UDP header). It must
// be called once the payload is in place. IPv6 requires a non-zero checksum,
// so a computed 0 is transmitted as 0xffff (RFC 8200 section 8.1).
func (u *UDP) SetChecksum(src, dst net.IP, segment []byte) {
	segment[6], segment[7] = 0, 0

	var sum uint32
	add := func(b []byte) {
		for i := 0; i+1 < len(b); i += 2 {
			sum += uint32(b[i])<<8 | uint32(b[i+1])
		}
		if len(b)%2 == 1 {
			sum += uint32(b[len(b)-1]) << 8
		}
	}

	add(src.To16())
	add(dst.To16())
	length := uint32(len(segment))
	sum += length >> 16
	sum += length & 0xffff
	sum += uint32(UDPProto)
	add(segment)

	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}

	c := ^uint16(sum)
	if c == 0 {
		c = 0xffff
	}
	binary.BigEndian.PutUint16(segment[6:], c)
	u.Checksum = int(c)
}
