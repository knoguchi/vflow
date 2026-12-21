package main

import (
	"encoding/binary"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	logger = log.New(io.Discard, "", 0)

	dir, err := os.MkdirTemp("", "vflow-test")
	if err != nil {
		log.Fatal(err)
	}

	opts = testOptions(dir)
	code := m.Run()

	os.RemoveAll(dir)
	os.Exit(code)
}

// testOptions returns the shared options used by the listener tests.
// Ports are chosen free at startup and all state lives under dir.
func testOptions(dir string) *Options {
	o := NewOptions()
	o.Verbose = true
	o.Logger = logger
	o.VFlowConfigPath = dir
	o.DynWorkers = false
	o.ProducerEnabled = false
	o.IPFIXRPCEnabled = false
	o.StatsEnabled = false

	o.SFlowAddr, o.SFlowPort = "127.0.0.1", freeUDPPort()
	o.SFlowWorkers, o.SFlowUDPSize = 2, 1500

	o.IPFIXAddr, o.IPFIXPort = "127.0.0.1", freeUDPPort()
	o.IPFIXWorkers, o.IPFIXUDPSize = 2, 1500
	o.IPFIXTplCacheFile = dir + "/ipfix.templates"

	o.NetflowV5Addr, o.NetflowV5Port = "127.0.0.1", freeUDPPort()
	o.NetflowV5Workers, o.NetflowV5UDPSize = 2, 1500

	o.NetflowV9Addr, o.NetflowV9Port = "127.0.0.1", freeUDPPort()
	o.NetflowV9Workers, o.NetflowV9UDPSize = 2, 1500
	o.NetflowV9TplCacheFile = dir + "/netflowv9.templates"

	return o
}

// freeUDPPort asks the kernel for an unused loopback UDP port.
func freeUDPPort() int {
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

// sendUDP delivers one datagram to 127.0.0.1:port.
func sendUDP(t *testing.T, port int, payload []byte) {
	t.Helper()
	c, err := net.DialUDP("udp", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Write(payload); err != nil {
		t.Fatal(err)
	}
}

// waitMsg receives one message from ch or fails after a few seconds.
func waitMsg(t *testing.T, ch <-chan []byte) []byte {
	t.Helper()
	select {
	case b := <-ch:
		return b
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a decoded message")
		return nil
	}
}

// expectNoMsg fails if a message shows up on ch within a short window.
func expectNoMsg(t *testing.T, ch <-chan []byte) {
	t.Helper()
	select {
	case b := <-ch:
		t.Fatalf("unexpected message: %s", b)
	case <-time.After(300 * time.Millisecond):
	}
}

// waitFor polls cond until it returns true or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// v5Packet builds a NetFlow v5 datagram carrying the given number of flows.
// Flow i has source 10.0.0.i and destination 192.168.0.i, ports 1000+i and 2000+i.
func v5Packet(flows int) []byte {
	b := make([]byte, 24+48*flows)
	binary.BigEndian.PutUint16(b[0:], 5)
	binary.BigEndian.PutUint16(b[2:], uint16(flows))
	binary.BigEndian.PutUint32(b[4:], 1000)       // sys uptime
	binary.BigEndian.PutUint32(b[8:], 1500000000) // unix secs
	for i := 0; i < flows; i++ {
		r := b[24+48*i:]
		copy(r[0:4], net.IPv4(10, 0, 0, byte(i)).To4())
		copy(r[4:8], net.IPv4(192, 168, 0, byte(i)).To4())
		binary.BigEndian.PutUint32(r[16:], 10)  // dPkts
		binary.BigEndian.PutUint32(r[20:], 100) // dOctets
		binary.BigEndian.PutUint16(r[32:], uint16(1000+i))
		binary.BigEndian.PutUint16(r[34:], uint16(2000+i))
		r[38] = 6 // tcp
	}
	return b
}

// ipfixTemplateAndData builds an IPFIX message with template 256
// (sourceIPv4Address, destinationIPv4Address) followed by one data record.
func ipfixTemplateAndData(src, dst net.IP) []byte {
	tpl := []byte{
		0, 2, 0, 16, // template set, length 16
		1, 0, 0, 2, // template id 256, two fields
		0, 8, 0, 4, // sourceIPv4Address, 4 bytes
		0, 12, 0, 4, // destinationIPv4Address, 4 bytes
	}
	data := []byte{
		1, 0, 0, 12, // data set for template 256, length 12
	}
	data = append(data, src.To4()...)
	data = append(data, dst.To4()...)

	body := append(tpl, data...)
	hdr := make([]byte, 16)
	binary.BigEndian.PutUint16(hdr[0:], 10)
	binary.BigEndian.PutUint16(hdr[2:], uint16(16+len(body)))
	binary.BigEndian.PutUint32(hdr[4:], 1500000000)
	binary.BigEndian.PutUint32(hdr[8:], 1)
	binary.BigEndian.PutUint32(hdr[12:], 7) // observation domain
	return append(hdr, body...)
}

// nf9Packet builds a NetFlow v9 export with a template (id 256) and one
// data record in the same packet when withData is true.
func nf9Packet(src, dst net.IP, withData bool) []byte {
	tplBody := []byte{1, 0, 0, 2, 0, 8, 0, 4, 0, 12, 0, 4} // id 256, two fields
	tplSet := append([]byte{0, 0, 0, byte(4 + len(tplBody))}, tplBody...)
	body := tplSet
	if withData {
		rec := append(append([]byte{}, src.To4()...), dst.To4()...)
		dataSet := append([]byte{1, 0, 0, byte(4 + len(rec))}, rec...)
		body = append(body, dataSet...)
	}
	hdr := make([]byte, 20)
	binary.BigEndian.PutUint16(hdr[0:], 9)
	binary.BigEndian.PutUint16(hdr[2:], 1)
	binary.BigEndian.PutUint32(hdr[4:], 1000)
	binary.BigEndian.PutUint32(hdr[8:], 1500000000)
	binary.BigEndian.PutUint32(hdr[12:], 1)
	binary.BigEndian.PutUint32(hdr[16:], 42)
	return append(hdr, body...)
}

func itoa(i int) string { return strconv.Itoa(i) }

// waitClosed fails unless ch is closed (after any queued items are drained).
func waitClosed[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("channel was not closed by shutdown")
		}
	}
}
