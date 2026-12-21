//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    disc.go
//: details: discovery vFlow nodes by multicasting
//: author:  Mehrdad Arshad Rad
//: date:    04/17/2017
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

// Package discovery handles finding vFlow nodes through multicasting
package discovery

import (
	"errors"
	"net"
	"strconv"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

type vFlowServer struct {
	timestamp int64
}

// Discovery finds vflow nodes on the local network through multicast.
type Discovery struct {
	vFlowServers map[string]vFlowServer
	mu           sync.RWMutex
}

var errMCInterfaceNotAvail = errors.New("multicast interface not available")

// Run announces this node by sending a multicast hello packet to ip and port.
func Run(ip, port string) error {
	tick := time.NewTicker(1 * time.Second)

	p, err := strconv.Atoi(port)
	if err != nil {
		return err
	}

	c, err := net.DialUDP("udp", nil, &net.UDPAddr{
		IP:   net.ParseIP(ip),
		Port: p,
	})

	b := []byte("hello vflow")

	if err != nil {
		return err
	}

	for {
		<-tick.C
		c.Write(b)
	}
}

// Listen receives hello packets on ip and port and records the nodes that
// announce themselves.
func Listen(ip, port string) (*Discovery, error) {
	var (
		conn any
		buff = make([]byte, 1500)
		disc = &Discovery{
			vFlowServers: make(map[string]vFlowServer, 10),
		}
	)

	c, err := net.ListenPacket("udp", net.JoinHostPort(
		ip,
		port,
	))

	if err != nil {
		return nil, err
	}

	ifs, err := getMulticastIfs()
	if err != nil {
		return nil, err
	}

	if net.ParseIP(ip).To4() != nil {
		conn = ipv4.NewPacketConn(c)
		for _, i := range ifs {
			err = conn.(*ipv4.PacketConn).JoinGroup(
				&i,
				&net.UDPAddr{IP: net.ParseIP(ip)},
			)
			if err != nil {
				return nil, err
			}
		}
	} else {
		conn = ipv6.NewPacketConn(c)
		for _, i := range ifs {
			err = conn.(*ipv6.PacketConn).JoinGroup(
				&i,
				&net.UDPAddr{IP: net.ParseIP(ip)},
			)
			if err != nil {
				return nil, err
			}
		}
	}

	laddrs, err := getLocalIPs()
	if err != nil {
		return nil, err
	}

	go func() {
		read := func(b []byte) (net.Addr, error) {
			var addr net.Addr
			var err error

			if net.ParseIP(ip).To4() != nil {
				_, _, addr, err = conn.(*ipv4.PacketConn).ReadFrom(b)
			} else {
				_, _, addr, err = conn.(*ipv6.PacketConn).ReadFrom(b)
			}
			return addr, err
		}

		disc.receive(read, laddrs, buff)
	}()

	return disc, nil
}

// receive records hello packets from read until the socket is closed.
// Read errors other than net.ErrClosed are skipped.
func (d *Discovery) receive(read func([]byte) (net.Addr, error), laddrs map[string]struct{}, buf []byte) {
	for {
		addr, err := read(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			continue
		}

		d.record(addr, laddrs)
	}
}

// record stores the sender of a hello packet, ignoring our own addresses
func (d *Discovery) record(addr net.Addr, laddrs map[string]struct{}) {
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return
	}

	if _, ok := laddrs[host]; ok {
		return
	}

	d.mu.Lock()
	d.vFlowServers[host] = vFlowServer{time.Now().Unix()}
	d.mu.Unlock()
}

// Nodes returns the addresses of the vflow nodes seen so far.
func (d *Discovery) Nodes() []string {
	var servers []string

	now := time.Now().Unix()

	d.mu.Lock()

	for ip, server := range d.vFlowServers {
		if now-server.timestamp < 300 {
			servers = append(servers, ip)
		} else {
			delete(d.vFlowServers, ip)
		}
	}

	d.mu.Unlock()

	return servers
}

func getMulticastIfs() ([]net.Interface, error) {
	var out []net.Interface

	ifs, err := net.Interfaces()
	if err != nil {
		return nil, err
	}

	for _, i := range ifs {
		if i.Flags == 19 {
			out = append(out, i)
		}
	}

	if len(out) < 1 {
		return nil, errMCInterfaceNotAvail
	}

	return out, nil
}

func getLocalIPs() (map[string]struct{}, error) {
	ips := make(map[string]struct{})

	ifs, err := net.Interfaces()
	if err != nil {
		return nil, err
	}

	for _, i := range ifs {
		addrs, err := i.Addrs()
		if err != nil || i.Flags != 19 {
			continue
		}
		for _, addr := range addrs {
			ip, _, _ := net.ParseCIDR(addr.String())
			ips[ip.String()] = struct{}{}
		}
	}

	return ips, nil
}
