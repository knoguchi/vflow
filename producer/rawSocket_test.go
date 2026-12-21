package producer

import (
	"bufio"
	"errors"
	"io/fs"
	"net"
	"testing"
	"time"
)

// listenTCP starts a loopback listener and returns it with a channel of accepted connections.
func listenTCP(t *testing.T) (net.Listener, <-chan net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	conns := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns <- c
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		for {
			select {
			case c := <-conns:
				c.Close()
			default:
				return
			}
		}
	})
	return ln, conns
}

// scriptedConn is a net.Conn whose Write returns the queued errors in order,
// then succeeds. Only Write is implemented.
type scriptedConn struct {
	net.Conn
	errs []error
}

func (s *scriptedConn) Write(b []byte) (int, error) {
	if len(s.errs) > 0 {
		err := s.errs[0]
		s.errs = s.errs[1:]
		return 0, err
	}
	return len(b), nil
}

func TestRawSocketLoad(t *testing.T) {
	path := writeConfig(t, "url: 10.0.0.1:9999\nprotocol: udp\nretry-max: 7\n")
	rs := new(RawSocket)
	if err := rs.load(path); err != nil {
		t.Fatal(err)
	}
	want := RawSocketConfig{URL: "10.0.0.1:9999", Protocol: "udp", MaxRetry: 7}
	if rs.config != want {
		t.Errorf("config = %+v, want %+v", rs.config, want)
	}
}

func TestRawSocketLoadErrors(t *testing.T) {
	rs := new(RawSocket)
	if err := rs.load(writeConfig(t, "url: [unterminated")); err == nil {
		t.Error("invalid yaml: want error")
	}
	err := rs.load("/nonexistent/vflow/rawsocket.yaml")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing file: err = %v, want ErrNotExist", err)
	}
}

func TestRawSocketSetupDialsConfiguredURL(t *testing.T) {
	ln, conns := listenTCP(t)
	path := writeConfig(t, "url: "+ln.Addr().String()+"\nprotocol: tcp\nretry-max: 5\n")

	rs := new(RawSocket)
	if err := rs.setup(path, testLogger()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer rs.connection.Close()

	if rs.config.MaxRetry != 5 {
		t.Errorf("MaxRetry = %d, want 5", rs.config.MaxRetry)
	}
	select {
	case <-conns:
	case <-time.After(2 * time.Second):
		t.Fatal("setup did not connect to the configured URL")
	}
}

func TestRawSocketSetupFailures(t *testing.T) {
	t.Run("missing config", func(t *testing.T) {
		rs := new(RawSocket)
		if err := rs.setup("/nonexistent/vflow/rawsocket.yaml", testLogger()); err == nil {
			t.Error("want error for missing config file")
		}
	})
	t.Run("dial refused", func(t *testing.T) {
		path := writeConfig(t, "url: "+closedAddr(t)+"\n")
		rs := new(RawSocket)
		if err := rs.setup(path, testLogger()); err == nil {
			t.Error("want dial error")
		}
	})
}

func TestRawSocketInputMsgWritesLines(t *testing.T) {
	ln, conns := listenTCP(t)
	path := writeConfig(t, "url: "+ln.Addr().String()+"\n")
	rs := new(RawSocket)
	if err := rs.setup(path, testLogger()); err != nil {
		t.Fatal(err)
	}
	defer rs.connection.Close()

	server := <-conns
	ch := make(chan []byte)
	done := make(chan struct{})
	var ec uint64
	go func() {
		rs.inputMsg("topic", ch, &ec)
		close(done)
	}()
	ch <- []byte("alpha")
	ch <- []byte("beta")
	close(ch)
	<-done

	r := bufio.NewReader(server)
	server.SetReadDeadline(time.Now().Add(2 * time.Second))
	for _, want := range []string{"alpha\n", "beta\n"} {
		got, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	if ec != 0 {
		t.Errorf("error count = %d, want 0", ec)
	}
}

func TestRawSocketInputMsgRetriesThenGivesUp(t *testing.T) {
	boom := errors.New("write: connection reset")
	rs := &RawSocket{
		connection: &scriptedConn{errs: []error{boom, boom, boom, boom, boom, boom}},
		config:     RawSocketConfig{URL: "unused", Protocol: "tcp", MaxRetry: 2},
		logger:     testLogger(),
	}
	ch := make(chan []byte, 2)
	ch <- []byte("one")
	ch <- []byte("two")
	close(ch)
	var ec uint64
	rs.inputMsg("topic", ch, &ec)
	// each message: 1 attempt + MaxRetry(2) retries = 3 failed writes
	if ec != 6 {
		t.Errorf("error count = %d, want 6", ec)
	}
}

func TestRawSocketInputMsgReconnectsOnBrokenPipe(t *testing.T) {
	ln, conns := listenTCP(t)
	rs := &RawSocket{
		connection: &scriptedConn{errs: []error{errors.New("write: broken pipe")}},
		config:     RawSocketConfig{URL: ln.Addr().String(), Protocol: "tcp", MaxRetry: 0},
		logger:     testLogger(),
	}
	ch := make(chan []byte, 2)
	ch <- []byte("lost")
	ch <- []byte("second")
	close(ch)
	var ec uint64
	rs.inputMsg("topic", ch, &ec)

	if ec != 1 {
		t.Errorf("error count = %d, want 1", ec)
	}
	server := <-conns
	server.SetReadDeadline(time.Now().Add(2 * time.Second))
	got, err := bufio.NewReader(server).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if got != "second\n" {
		t.Errorf("after reconnect got %q, want %q", got, "second\n")
	}
}

func TestRawSocketInputMsgBrokenPipeReconnectFails(t *testing.T) {
	conn := &scriptedConn{errs: []error{errors.New("write: broken pipe")}}
	rs := &RawSocket{
		connection: conn,
		config:     RawSocketConfig{URL: closedAddr(t), Protocol: "tcp", MaxRetry: 0},
		logger:     testLogger(),
	}
	ch := make(chan []byte, 1)
	ch <- []byte("msg")
	close(ch)
	var ec uint64
	rs.inputMsg("topic", ch, &ec)
	if ec != 1 {
		t.Errorf("error count = %d, want 1", ec)
	}
	if rs.connection != conn {
		t.Error("connection replaced although reconnect failed")
	}
}
