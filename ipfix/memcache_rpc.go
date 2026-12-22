//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    memcache_rpc.go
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

package ipfix

import (
	"errors"
	"log"
	"net"
	"net/rpc"
	"strconv"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

// defaultRPCPort is the TCP port the IPFIX template RPC listens on
const defaultRPCPort = 8085

// IRPC answers template lookups from a MemCache. Its Get method is served over
// net/rpc.
type IRPC struct {
	reqCount uint64
	mCache   MemCache
}

// RPCClient is a connection to a remote template RPC server.
type RPCClient struct {
	conn *rpc.Client
}

// RPCConfig configures template RPC: whether it is enabled, the TCP port it
// uses, and the logger for its messages.
type RPCConfig struct {
	Enabled bool
	Port    int
	Addr    net.IP
	Logger  *log.Logger
}

// RPCRequest identifies one template by its template ID, the exporter IP, and
// the observation domain ID.
type RPCRequest struct {
	ID    uint16
	IP    net.IP
	SrcID uint32
}

type vFlowServer struct {
	timestamp int64
}

// Discovery finds peer collectors on the local network by multicast, so
// template lookups can reach them.
type Discovery struct {
	conn         any
	group        net.IP
	port         int
	vFlowServers map[string]vFlowServer
	mu           sync.RWMutex
}

var (
	errNotAvail            = errors.New("the template is not available")
	errMCInterfaceNotAvail = errors.New("multicast interface not available")
)

// NewRPC returns an IRPC that serves lookups from mCache.
func NewRPC(mCache MemCache) *IRPC {
	return &IRPC{
		reqCount: 0,
		mCache:   mCache,
	}
}

// Get copies the template named by req from the cache into resp. It is the
// net/rpc method.
func (r *IRPC) Get(req RPCRequest, resp *TemplateRecord) error {
	var ok bool

	*resp, ok = r.mCache.retrieve(req.ID, req.IP, req.SrcID)
	if !ok {
		return errNotAvail
	}

	return nil
}

// RPCServer listens for template lookups on config.Port and serves them from
// mCache until the listener fails.
func RPCServer(mCache MemCache, config *RPCConfig) error {
	// Use a dedicated server: rpc.Register on the default server is first-wins,
	// so a second call would keep serving the first cache.
	srv := rpc.NewServer()
	if err := srv.Register(NewRPC(mCache)); err != nil {
		return err
	}
	l, err := net.Listen("tcp", ":"+strconv.Itoa(rpcPort(config)))
	if err != nil {
		return err
	}

	srv.Accept(l)

	return nil
}

// rpcPort returns the configured RPC port, or the default when unset.
func rpcPort(config *RPCConfig) int {
	if config.Port == 0 {
		return defaultRPCPort
	}
	return config.Port
}

// rpcAddr returns the host:port a peer's RPC server listens on.
func rpcAddr(host string, config *RPCConfig) string {
	return net.JoinHostPort(host, strconv.Itoa(rpcPort(config)))
}

// NewRPCClient connects to the template RPC server at r, a host name or IP
// address, on the default port 8085.
func NewRPCClient(r string) (*RPCClient, error) {
	return dialRPC(net.JoinHostPort(r, strconv.Itoa(defaultRPCPort)))
}

// dialRPC connects to an RPC server at hostport
func dialRPC(raddr string) (*RPCClient, error) {
	conn, err := net.DialTimeout("tcp", raddr, 1*time.Second)
	if err != nil {
		return nil, err
	}

	return &RPCClient{conn: rpc.NewClient(conn)}, nil
}

// Get asks the remote server for the template named by req.
func (c *RPCClient) Get(req RPCRequest) (*TemplateRecord, error) {
	var tr *TemplateRecord

	err := c.conn.Call("IRPC.Get", req, &tr)

	return tr, err
}

// RPC finds peer collectors and answers their template lookups from m. It does
// nothing unless config.Enabled is set.
func RPC(m MemCache, config *RPCConfig) {
	if !config.Enabled {
		return
	}

	disc, err := vFlowDiscovery()
	if err != nil {
		config.Logger.Println(err)
		config.Logger.Println("RPC has been disabled")
		return
	}

	go RPCServer(m, config)

	config.Logger.Println("ipfix RPC enabled")
	throttle := time.Tick(time.Duration(1e6/10) * time.Microsecond)

	for {
		req := <-rpcChan

		for _, rpcServer := range disc.rpcServers() {
			r, err := dialRPC(rpcAddr(rpcServer, config))
			if err != nil {
				config.Logger.Println(err)
				continue
			}

			tr, err := r.Get(req)
			r.conn.Close()

			if err != nil {
				continue
			}

			m.insert(req.ID, req.IP, *tr, req.SrcID)
			break
		}

		<-throttle
	}
}
func vFlowDiscovery() (*Discovery, error) {
	disc := &Discovery{
		group: net.ParseIP("224.0.0.55"),
		port:  1024,
	}

	if err := disc.mConn(); err != nil {
		return nil, err
	}

	if disc.group.To4() != nil {
		go disc.startV4()
	} else {
		go disc.startV6()
	}

	return disc, nil
}

func (d *Discovery) mConn() error {
	addr := net.JoinHostPort("", strconv.Itoa(d.port))
	c, err := net.ListenPacket("udp", addr)
	if err != nil {
		return err
	}

	ifs, err := getMulticastIfs()
	if err != nil {
		return err
	}

	if d.group.To4() != nil {
		d.conn = ipv4.NewPacketConn(c)
		for _, i := range ifs {
			err = d.conn.(*ipv4.PacketConn).JoinGroup(
				&i,
				&net.UDPAddr{IP: d.group},
			)
			if err != nil {
				return err
			}
		}
	} else {
		d.conn = ipv6.NewPacketConn(c)
		for _, i := range ifs {
			err = d.conn.(*ipv6.PacketConn).JoinGroup(
				&i,
				&net.UDPAddr{IP: d.group},
			)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (d *Discovery) receiverV4() {
	var b = make([]byte, 1500)

	d.mu.Lock()
	d.vFlowServers = make(map[string]vFlowServer, 10)
	d.mu.Unlock()
	conn := d.conn.(*ipv4.PacketConn)
	laddrs, err := getLocalIPs()
	if err != nil {
		log.Fatal(err)
	}

	for {
		_, _, addr, err := conn.ReadFrom(b)
		if err != nil {
			continue
		}

		host, _, err := net.SplitHostPort(addr.String())
		if err != nil {
			continue
		}

		if _, ok := laddrs[host]; ok {
			continue
		}

		d.mu.Lock()
		d.vFlowServers[host] = vFlowServer{time.Now().Unix()}
		d.mu.Unlock()
	}
}

func (d *Discovery) startV4() {
	tick := time.NewTicker(1 * time.Second)

	b := []byte("Hello vFlow")
	conn := d.conn.(*ipv4.PacketConn)
	conn.SetTTL(2)
	go d.receiverV4()

	for {
		<-tick.C
		conn.WriteTo(b, nil, &net.UDPAddr{IP: d.group, Port: d.port})
	}
}

func (d *Discovery) receiverV6() {
	var b = make([]byte, 1500)

	d.mu.Lock()
	d.vFlowServers = make(map[string]vFlowServer, 10)
	d.mu.Unlock()
	conn := d.conn.(*ipv6.PacketConn)
	laddrs, err := getLocalIPs()
	if err != nil {
		log.Fatal(err)
	}

	for {
		_, _, addr, err := conn.ReadFrom(b)
		if err != nil {
			continue
		}

		host, _, err := net.SplitHostPort(addr.String())
		if err != nil {
			continue
		}

		if _, ok := laddrs[host]; ok {
			continue
		}

		d.mu.Lock()
		d.vFlowServers[host] = vFlowServer{time.Now().Unix()}
		d.mu.Unlock()
	}
}

func (d *Discovery) startV6() {
	tick := time.NewTicker(1 * time.Second)

	b := []byte("Hello vFlow")
	conn := d.conn.(*ipv6.PacketConn)
	conn.SetHopLimit(2)
	go d.receiverV6()

	for {
		<-tick.C
		conn.WriteTo(b, nil, &net.UDPAddr{IP: d.group, Port: d.port})
	}
}

func (d *Discovery) rpcServers() []string {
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
