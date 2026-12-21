package producer

import (
	"bufio"
	"errors"
	"io"
	"io/fs"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

type natsPub struct {
	subject string
	payload string
}

// fakeNATS speaks just enough of the NATS text protocol for nats.Connect and
// Publish. It reports every PUB on pubs.
func fakeNATS(t *testing.T) (addr string, pubs <-chan natsPub) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	ch := make(chan natsPub, 16)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeNATS(c, ch)
		}
	}()
	return ln.Addr().String(), ch
}

func serveFakeNATS(c net.Conn, pubs chan<- natsPub) {
	defer c.Close()
	if _, err := io.WriteString(c, `INFO {"server_id":"fake","version":"2.10.0","proto":1,"max_payload":1048576}`+"\r\n"); err != nil {
		return
	}
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		switch fields[0] {
		case "PING":
			io.WriteString(c, "PONG\r\n")
		case "PUB":
			n, err := strconv.Atoi(fields[len(fields)-1])
			if err != nil {
				return
			}
			payload := make([]byte, n+2) // payload plus trailing CRLF
			if _, err := io.ReadFull(r, payload); err != nil {
				return
			}
			pubs <- natsPub{subject: fields[1], payload: string(payload[:n])}
		}
	}
}

func TestNATSLoad(t *testing.T) {
	n := new(NATS)
	if err := n.load(writeConfig(t, "url: nats://example:4222\n")); err != nil {
		t.Fatal(err)
	}
	if n.config.URL != "nats://example:4222" {
		t.Errorf("URL = %q", n.config.URL)
	}
	if err := n.load(writeConfig(t, "url: [")); err == nil {
		t.Error("invalid yaml: want error")
	}
	if err := n.load("/nonexistent/vflow/nats.yaml"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing file: err = %v, want ErrNotExist", err)
	}
}

func TestNATSSetupFailures(t *testing.T) {
	t.Run("missing config", func(t *testing.T) {
		n := new(NATS)
		if err := n.setup("/nonexistent/vflow/nats.yaml", testLogger()); err == nil {
			t.Error("want error for missing config file")
		}
	})
	t.Run("connection refused", func(t *testing.T) {
		n := new(NATS)
		if err := n.setup(writeConfig(t, "url: nats://"+closedAddr(t)+"\n"), testLogger()); err == nil {
			t.Error("want connect error")
		}
	})
}

func TestNATSSetupAndPublish(t *testing.T) {
	addr, pubs := fakeNATS(t)
	n := new(NATS)
	if err := n.setup(writeConfig(t, "url: nats://"+addr+"\n"), testLogger()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer n.connection.Close()

	ch := make(chan []byte)
	done := make(chan struct{})
	var ec uint64
	go func() {
		n.inputMsg("flows", ch, &ec)
		close(done)
	}()
	ch <- []byte("hello")
	ch <- []byte("world")
	close(ch)
	<-done

	for _, want := range []string{"hello", "world"} {
		select {
		case got := <-pubs:
			if got.subject != "flows" || got.payload != want {
				t.Errorf("published %+v, want subject=flows payload=%s", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no publish received for %q", want)
		}
	}
	if ec != 0 {
		t.Errorf("error count = %d, want 0", ec)
	}
}

func TestNATSInputMsgCountsPublishErrors(t *testing.T) {
	addr, _ := fakeNATS(t)
	n := new(NATS)
	if err := n.setup(writeConfig(t, "url: nats://"+addr+"\n"), testLogger()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	n.connection.Close() // every Publish now fails with ErrConnectionClosed

	ch := make(chan []byte, 2)
	ch <- []byte("a")
	ch <- []byte("b")
	close(ch)
	var ec uint64
	n.inputMsg("flows", ch, &ec)
	if ec != 2 {
		t.Errorf("error count = %d, want 2", ec)
	}
}
