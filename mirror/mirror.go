//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    mirror.go
//: details: mirror replicates IPFIX UDP packets to 3rd party collector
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
	"net"
	"syscall"
)

const (
	// IPv4HLen is IP version 4 header length
	IPv4HLen = 20

	// IPv6HLen is IP version 6 header length
	IPv6HLen = 40

	// UDPHLen is UDP header length
	UDPHLen = 8

	// UDPProto is UDP protocol IANA number
	UDPProto = 17
)

// Conn is a raw socket that sends packets to one remote address.
type Conn struct {
	family int
	sotype int
	proto  int
	fd     int
	raddr  syscall.Sockaddr
}

// IP is the network-layer header of a mirrored packet, implemented by IPv4 and
// IPv6.
type IP interface {
	Marshal() []byte
	SetLen([]byte, int)
	SetAddrs([]byte, net.IP, net.IP)
}
