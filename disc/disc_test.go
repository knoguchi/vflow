package discovery

import (
	"errors"
	"net"
	"sort"
	"testing"
	"time"
)

func TestNodesFiltersStaleServers(t *testing.T) {
	now := time.Now().Unix()
	d := &Discovery{vFlowServers: map[string]vFlowServer{
		"10.0.0.1": {timestamp: now},
		"10.0.0.2": {timestamp: now - 299},
		"10.0.0.3": {timestamp: now - 300},
		"10.0.0.4": {timestamp: now - 3600},
	}}

	nodes := d.Nodes()
	sort.Strings(nodes)
	if want := []string{"10.0.0.1", "10.0.0.2"}; len(nodes) != 2 || nodes[0] != want[0] || nodes[1] != want[1] {
		t.Fatalf("Nodes() = %v, want %v", nodes, want)
	}

	if _, ok := d.vFlowServers["10.0.0.3"]; ok {
		t.Error("server at exactly 300s old should be evicted")
	}
	if _, ok := d.vFlowServers["10.0.0.4"]; ok {
		t.Error("stale server should be evicted from the map")
	}
	if len(d.vFlowServers) != 2 {
		t.Errorf("map has %d entries, want 2", len(d.vFlowServers))
	}
}

func TestNodesEmpty(t *testing.T) {
	d := &Discovery{vFlowServers: map[string]vFlowServer{}}
	if nodes := d.Nodes(); len(nodes) != 0 {
		t.Fatalf("Nodes() = %v, want empty", nodes)
	}
}

func TestRunBadPort(t *testing.T) {
	if err := Run("127.0.0.1", "not-a-port"); err == nil {
		t.Fatal("expected error for non-numeric port")
	}
}

func TestRunSendsHelloOverLoopback(t *testing.T) {
	recv, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Skip("loopback UDP unavailable:", err)
	}
	defer recv.Close()

	_, port, _ := net.SplitHostPort(recv.LocalAddr().String())

	// Run never returns; the goroutine is left to exit with the test binary.
	go Run("127.0.0.1", port)

	recv.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	n, _, err := recv.ReadFrom(buf)
	if err != nil {
		t.Fatal("no hello received:", err)
	}
	if string(buf[:n]) != "hello vflow" {
		t.Errorf("payload = %q, want %q", buf[:n], "hello vflow")
	}
}

func TestListenBadAddress(t *testing.T) {
	if _, err := Listen("999.1.1.1", "0"); err == nil {
		t.Fatal("expected error for invalid listen address")
	}
}

func TestListenUnicastFails(t *testing.T) {
	// A unicast address is never a valid multicast group, so Listen must fail
	// whether or not the host has a multicast interface.
	if _, err := Listen("127.0.0.1", "0"); err == nil {
		t.Fatal("expected error when joining a non-multicast group")
	}
}

func TestListenMulticastIfsAvailable(t *testing.T) {
	ifs, err := getMulticastIfs()
	if err != nil {
		if err != errMCInterfaceNotAvail {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Skip("no multicast interface on this host")
	}
	if len(ifs) == 0 {
		t.Fatal("getMulticastIfs returned no interfaces and no error")
	}
	for _, i := range ifs {
		if i.Flags != 19 {
			t.Errorf("interface %s flags = %d, want 19", i.Name, i.Flags)
		}
	}

}

func TestGetLocalIPsParses(t *testing.T) {
	ips, err := getLocalIPs()
	if err != nil {
		t.Fatal(err)
	}
	for ip := range ips {
		if net.ParseIP(ip) == nil {
			t.Errorf("local ip %q does not parse", ip)
		}
	}
}

func TestRecordStoresRemoteSender(t *testing.T) {
	d := &Discovery{vFlowServers: map[string]vFlowServer{}}
	local := map[string]struct{}{"10.9.9.9": {}}

	d.record(&net.UDPAddr{IP: net.ParseIP("10.1.2.3"), Port: 4000}, local)
	if s, ok := d.vFlowServers["10.1.2.3"]; !ok || s.timestamp == 0 {
		t.Fatalf("remote sender not recorded: %+v", d.vFlowServers)
	}
	if nodes := d.Nodes(); len(nodes) != 1 || nodes[0] != "10.1.2.3" {
		t.Errorf("Nodes() = %v, want [10.1.2.3]", nodes)
	}
}

func TestRecordIgnoresOwnAddress(t *testing.T) {
	d := &Discovery{vFlowServers: map[string]vFlowServer{}}
	local := map[string]struct{}{"10.9.9.9": {}}

	d.record(&net.UDPAddr{IP: net.ParseIP("10.9.9.9"), Port: 4000}, local)
	if len(d.vFlowServers) != 0 {
		t.Errorf("own address recorded: %+v", d.vFlowServers)
	}
}

func TestRecordIgnoresUnparseableAddr(t *testing.T) {
	d := &Discovery{vFlowServers: map[string]vFlowServer{}}

	d.record(fakeAddr("no-port-here"), nil)
	if len(d.vFlowServers) != 0 {
		t.Errorf("bad address recorded: %+v", d.vFlowServers)
	}
}

type fakeAddr string

func (a fakeAddr) Network() string { return "udp" }
func (a fakeAddr) String() string  { return string(a) }

func TestReceiveRecordsSendersUntilClosed(t *testing.T) {
	d := &Discovery{vFlowServers: map[string]vFlowServer{}}
	laddrs := map[string]struct{}{"10.9.9.9": {}}

	steps := []struct {
		addr net.Addr
		err  error
	}{
		{&net.UDPAddr{IP: net.ParseIP("10.1.2.3"), Port: 4000}, nil},
		{nil, errors.New("transient read error")},
		{&net.UDPAddr{IP: net.ParseIP("10.9.9.9"), Port: 4000}, nil}, // our own
		{fakeAddr("no-port"), nil},
		{&net.UDPAddr{IP: net.ParseIP("10.4.5.6"), Port: 4000}, nil},
	}
	i := 0
	read := func(b []byte) (net.Addr, error) {
		if i == len(steps) {
			return nil, net.ErrClosed
		}
		s := steps[i]
		i++
		return s.addr, s.err
	}

	d.receive(read, laddrs, make([]byte, 1500))

	if i != len(steps) {
		t.Fatalf("read consumed %d steps, want %d", i, len(steps))
	}
	nodes := d.Nodes()
	sort.Strings(nodes)
	if len(nodes) != 2 || nodes[0] != "10.1.2.3" || nodes[1] != "10.4.5.6" {
		t.Errorf("Nodes() = %v, want [10.1.2.3 10.4.5.6]", nodes)
	}
}
