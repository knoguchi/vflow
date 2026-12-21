//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    ethernet.go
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

package packet

import (
	"errors"
	"fmt"
)

// Datalink is the layer 2 header: source and destination MAC addresses, VLAN
// ID, and EtherType.
type Datalink struct {
	// SrcMAC represents source MAC address
	SrcMAC string

	// DstMAC represents destination MAC address
	DstMAC string

	// Vlan represents VLAN value
	Vlan int

	// EtherType represents upper layer type value
	EtherType uint16
}

const (
	// EtherTypeARP is Address Resolution Protocol EtherType value
	EtherTypeARP = 0x0806

	// EtherTypeIPv4 is Internet Protocol version 4 EtherType value
	EtherTypeIPv4 = 0x0800

	// EtherTypeIPv6 is Internet Protocol Version 6 EtherType value
	EtherTypeIPv6 = 0x86DD

	// EtherTypeLACP is Link Aggregation Control Protocol EtherType value
	EtherTypeLACP = 0x8809

	// EtherTypeIEEE8021Q is VLAN-tagged frame (IEEE 802.1Q) EtherType value
	EtherTypeIEEE8021Q = 0x8100
)

var (
	errShortEthernetHeaderLength = errors.New("the ethernet header is too small")
)

func (p *Packet) decodeEthernet() error {
	var (
		d   Datalink
		err error
	)

	if len(p.data) < 14 {
		return errShortEthernetHeaderLength
	}

	d, err = decodeIEEE802(p.data)
	if err != nil {
		return err
	}

	if d.EtherType == EtherTypeIEEE8021Q {
		// The tag is 4 bytes (TPID already read, TCI, inner EtherType), so the frame needs 18 bytes.
		if len(p.data) < 18 {
			return errShortEthernetLength
		}
		vlan := int(p.data[14])<<8 | int(p.data[15])

		// Build a new slice rather than rewriting the caller's buffer in place.
		stripped := make([]byte, 0, len(p.data)-4)
		stripped = append(stripped, p.data[:12]...)
		stripped = append(stripped, p.data[16:]...)
		p.data = stripped

		d, err = decodeIEEE802(p.data)
		if err != nil {
			return err
		}
		d.Vlan = vlan
	}

	p.L2 = d
	p.data = p.data[14:]

	return nil
}

func decodeIEEE802(b []byte) (Datalink, error) {
	var d Datalink

	if len(b) < 14 {
		return d, errShortEthernetLength
	}

	d.EtherType = uint16(b[13]) | uint16(b[12])<<8

	hwAddrFmt := "%0.2x:%0.2x:%0.2x:%0.2x:%0.2x:%0.2x"

	if d.EtherType != EtherTypeIEEE8021Q {
		d.DstMAC = fmt.Sprintf(hwAddrFmt, b[0], b[1], b[2], b[3], b[4], b[5])
		d.SrcMAC = fmt.Sprintf(hwAddrFmt, b[6], b[7], b[8], b[9], b[10], b[11])
	}

	return d, nil
}
