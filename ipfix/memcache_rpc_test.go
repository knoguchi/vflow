package ipfix

import (
	"bytes"
	"log"
	"net"
	"net/rpc"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

// multicastFlags is the net.Interface flag set that getMulticastIfs and
// getLocalIPs select on (up|broadcast|multicast).
const multicastFlags = net.FlagUp | net.FlagBroadcast | net.FlagMulticast

// hasMulticastIfs reports whether the host has interfaces the discovery code
// would use, so tests that need a host without them can skip.
func hasMulticastIfs() bool {
	_, err := getMulticastIfs()
	return err == nil
}

func TestIRPCGet(t *testing.T) {
	cache := GetCache("")
	cache.insert(300, testIP, TemplateRecord{TemplateID: 300, FieldCount: 4}, 0)
	r := NewRPC(cache)

	var resp TemplateRecord
	if err := r.Get(RPCRequest{ID: 300, IP: testIP}, &resp); err != nil {
		t.Fatal("unexpected error:", err)
	}
	if resp.TemplateID != 300 || resp.FieldCount != 4 {
		t.Errorf("Get returned %+v, want TemplateID 300 FieldCount 4", resp)
	}

	other := net.ParseIP("10.9.9.9")
	if err := r.Get(RPCRequest{ID: 300, IP: other}, &resp); err != errNotAvail {
		t.Errorf("Get for unknown exporter: err = %v, want errNotAvail", err)
	}
}

func TestIRPCOverSocket(t *testing.T) {
	cache := GetCache("")
	cache.insert(301, testIP, TemplateRecord{TemplateID: 301, FieldCount: 2}, 0)

	srv := rpc.NewServer()
	if err := srv.Register(NewRPC(cache)); err != nil {
		t.Fatal("register failed:", err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go srv.Accept(l)

	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c := &RPCClient{conn: rpc.NewClient(conn)}
	defer c.conn.Close()

	tr, err := c.Get(RPCRequest{ID: 301, IP: testIP})
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	if tr == nil || tr.TemplateID != 301 || tr.FieldCount != 2 {
		t.Errorf("remote Get returned %+v, want TemplateID 301 FieldCount 2", tr)
	}

	_, err = c.Get(RPCRequest{ID: 999, IP: testIP})
	if err == nil || !strings.Contains(err.Error(), errNotAvail.Error()) {
		t.Errorf("remote Get for missing template: err = %v", err)
	}
}

var (
	rpc8085Once sync.Once
	rpc8085Err  error
)

// startRPCServer runs RPCServer, which listens on the fixed port 8085,
// once per test process. It skips the caller when the port is unavailable.
func startRPCServer(t *testing.T) {
	t.Helper()
	rpc8085Once.Do(func() {
		cache := GetCache("")
		cache.insert(302, testIP, TemplateRecord{TemplateID: 302, FieldCount: 1}, 0)

		// Use a free port: a fixed port can be held by another process.
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			rpc8085Err = err
			return
		}
		rpcTestPort = l.Addr().(*net.TCPAddr).Port
		l.Close()

		errCh := make(chan error, 1)
		go func() { errCh <- RPCServer(cache, &RPCConfig{Port: rpcTestPort}) }()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			select {
			case err := <-errCh:
				rpc8085Err = err
				return
			default:
			}
			if c, err := net.DialTimeout("tcp", rpcTestAddr(), 50*time.Millisecond); err == nil {
				c.Close()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		rpc8085Err = errRPCNotReady
	})
	if rpc8085Err != nil {
		t.Skipf("RPCServer could not listen on a test port: %v", rpc8085Err)
	}
}

var errRPCNotReady = errorString("RPC server did not accept connections on the test port")

var rpcTestPort int

func rpcTestAddr() string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(rpcTestPort)) }

type errorString string

func (e errorString) Error() string { return string(e) }

func TestRPCServerAndNewRPCClient(t *testing.T) {
	startRPCServer(t)

	c, err := dialRPC(rpcTestAddr())
	if err != nil {
		t.Fatal("NewRPCClient failed:", err)
	}
	defer c.conn.Close()

	tr, err := c.Get(RPCRequest{ID: 302, IP: testIP})
	if err != nil {
		t.Fatal("unexpected error:", err)
	}
	if tr == nil || tr.TemplateID != 302 {
		t.Errorf("Get returned %+v, want TemplateID 302", tr)
	}

	if _, err := c.Get(RPCRequest{ID: 303, IP: testIP}); err == nil ||
		!strings.Contains(err.Error(), "the template is not available") {
		t.Errorf("Get for missing template: err = %v", err)
	}
}

func TestRPCServerPortInUse(t *testing.T) {
	startRPCServer(t)

	if err := RPCServer(GetCache(""), &RPCConfig{Port: rpcTestPort}); err == nil {
		t.Error("expected listen error while the test port is held")
	}
}

func TestRPCDisabledReturnsImmediately(t *testing.T) {
	done := make(chan struct{})
	go func() {
		RPC(GetCache(""), &RPCConfig{Enabled: false})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RPC with Enabled=false did not return")
	}
}

func TestRPCEnabledWithoutMulticastDisables(t *testing.T) {
	if hasMulticastIfs() {
		t.Skip("host has multicast interfaces; RPC would loop forever on discovery")
	}

	var logBuf bytes.Buffer
	logger := log.New(&logBuf, "", 0)
	done := make(chan struct{})
	go func() {
		RPC(GetCache(""), &RPCConfig{Enabled: true, Logger: logger})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RPC did not return without multicast interfaces")
	}

	if out := logBuf.String(); !strings.Contains(out, "RPC has been disabled") {
		t.Errorf("expected disable message in log, got %q", out)
	}
}

func TestGetMulticastIfs(t *testing.T) {
	ifs, err := getMulticastIfs()
	if err != nil {
		if err != errMCInterfaceNotAvail {
			t.Fatalf("unexpected error: %v", err)
		}
		all, _ := net.Interfaces()
		for _, i := range all {
			if i.Flags == multicastFlags {
				t.Errorf("interface %s has multicast flags but was not returned", i.Name)
			}
		}
		return
	}
	if len(ifs) == 0 {
		t.Fatal("no error but no interfaces returned")
	}
	for _, i := range ifs {
		if i.Flags != multicastFlags {
			t.Errorf("interface %s returned with flags %v", i.Name, i.Flags)
		}
	}
}

func TestGetLocalIPs(t *testing.T) {
	got, err := getLocalIPs()
	if err != nil {
		t.Fatal("unexpected error:", err)
	}

	want := make(map[string]struct{})
	all, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range all {
		if i.Flags != multicastFlags {
			continue
		}
		addrs, _ := i.Addrs()
		for _, a := range addrs {
			ip, _, _ := net.ParseCIDR(a.String())
			want[ip.String()] = struct{}{}
		}
	}
	if len(got) != len(want) {
		t.Errorf("getLocalIPs returned %d addresses, want %d", len(got), len(want))
	}
	for ip := range want {
		if _, ok := got[ip]; !ok {
			t.Errorf("address %s missing from getLocalIPs", ip)
		}
	}
}

func TestDiscoveryRPCServersPrunesStale(t *testing.T) {
	now := time.Now().Unix()
	d := &Discovery{vFlowServers: map[string]vFlowServer{
		"10.0.0.1": {now},
		"10.0.0.2": {now - 100},
		"10.0.0.3": {now - 1000},
	}}

	got := d.rpcServers()
	sort.Strings(got)
	want := []string{"10.0.0.1", "10.0.0.2"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("rpcServers() = %v, want %v", got, want)
	}
	if _, ok := d.vFlowServers["10.0.0.3"]; ok {
		t.Error("stale server 10.0.0.3 was not pruned")
	}
}

func TestDiscoveryMConnNoMulticastInterface(t *testing.T) {
	for _, group := range []string{"224.0.0.55", "ff02::55"} {
		d := &Discovery{group: net.ParseIP(group), port: 0}
		err := d.mConn()
		if hasMulticastIfs() {
			if err != nil {
				t.Skipf("cannot join %s here: %v", group, err)
			}
			continue
		}
		if err != errMCInterfaceNotAvail {
			t.Errorf("mConn(%s) err = %v, want errMCInterfaceNotAvail", group, err)
		}
	}
}

func TestVFlowDiscovery(t *testing.T) {
	d, err := vFlowDiscovery()
	if err != nil {
		if hasMulticastIfs() {
			t.Skipf("multicast discovery unavailable here: %v", err)
		}
		if d != nil || err != errMCInterfaceNotAvail {
			t.Errorf("vFlowDiscovery() = %v, %v; want nil and errMCInterfaceNotAvail", d, err)
		}
		return
	}
	if d.port != 1024 || !d.group.Equal(net.ParseIP("224.0.0.55")) {
		t.Errorf("discovery configured as group %v port %d", d.group, d.port)
	}
	if _, ok := d.conn.(*ipv4.PacketConn); !ok {
		t.Errorf("discovery conn is %T, want *ipv4.PacketConn", d.conn)
	}
}

// waitForServers polls rpcServers until host shows up or the deadline passes.
// The initial sleep lets the receiver goroutine finish its setup before the
// first locked read of the server map.
func waitForServers(t *testing.T, d *Discovery, host string) {
	t.Helper()
	time.Sleep(50 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range d.rpcServers() {
			if s == host {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("discovery did not record %s", host)
}

func TestDiscoveryReceiveV4(t *testing.T) {
	if l, err := getLocalIPs(); err == nil {
		if _, ok := l["127.0.0.1"]; ok {
			t.Skip("127.0.0.1 is a multicast-capable local address; cannot tell peers apart")
		}
	}

	recv, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot open IPv4 loopback socket: %v", err)
	}
	defer recv.Close()

	d := &Discovery{
		conn:  ipv4.NewPacketConn(recv),
		group: net.ParseIP("224.0.0.55"),
		port:  recv.LocalAddr().(*net.UDPAddr).Port,
	}
	go d.startV4()

	sender, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if _, err := sender.WriteTo([]byte("Hello vFlow"), recv.LocalAddr()); err != nil {
		t.Fatal(err)
	}

	waitForServers(t, d, "127.0.0.1")
}

func TestDiscoveryReceiveV6(t *testing.T) {
	recv, err := net.ListenPacket("udp6", "[::1]:0")
	if err != nil {
		t.Skipf("cannot open IPv6 loopback socket: %v", err)
	}
	defer recv.Close()

	d := &Discovery{
		conn:  ipv6.NewPacketConn(recv),
		group: net.ParseIP("ff02::55"),
		port:  recv.LocalAddr().(*net.UDPAddr).Port,
	}
	go d.startV6()

	sender, err := net.ListenPacket("udp6", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if _, err := sender.WriteTo([]byte("Hello vFlow"), recv.LocalAddr()); err != nil {
		t.Fatal(err)
	}

	waitForServers(t, d, "::1")
}
