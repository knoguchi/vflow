package producer

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

type nsqPub struct {
	topic string
	body  string
}

// fakeNSQd accepts the NSQ v2 protocol enough for go-nsq to identify and
// publish, and reports every PUB it receives on pubs.
func fakeNSQd(t *testing.T) (addr string, pubs <-chan nsqPub) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	ch := make(chan nsqPub, 16)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeNSQ(c, ch)
		}
	}()
	return ln.Addr().String(), ch
}

func serveFakeNSQ(c net.Conn, pubs chan<- nsqPub) {
	defer c.Close()
	r := bufio.NewReader(c)
	magic := make([]byte, 4)
	if _, err := io.ReadFull(r, magic); err != nil {
		return
	}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "IDENTIFY"):
			if _, err := readNSQBody(r); err != nil {
				return
			}
			writeNSQOK(c)
		case strings.HasPrefix(line, "PUB "):
			topic := strings.Fields(line)[1]
			body, err := readNSQBody(r)
			if err != nil {
				return
			}
			pubs <- nsqPub{topic: topic, body: string(body)}
			writeNSQOK(c)
		}
	}
}

func readNSQBody(r io.Reader) ([]byte, error) {
	var size uint32
	if err := binary.Read(r, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	body := make([]byte, size)
	_, err := io.ReadFull(r, body)
	return body, err
}

// writeNSQOK sends a response frame (type 0) carrying "OK".
func writeNSQOK(w io.Writer) {
	frame := make([]byte, 0, 10)
	frame = binary.BigEndian.AppendUint32(frame, 4+2)
	frame = binary.BigEndian.AppendUint32(frame, 0)
	frame = append(frame, "OK"...)
	w.Write(frame)
}

func TestNSQLoad(t *testing.T) {
	n := new(NSQ)
	if err := n.load(writeConfig(t, "server: nsq.example:4150\n")); err != nil {
		t.Fatal(err)
	}
	if n.config.Server != "nsq.example:4150" {
		t.Errorf("Server = %q", n.config.Server)
	}
	if err := n.load(writeConfig(t, "server: [")); err == nil {
		t.Error("invalid yaml: want error")
	}
	if err := n.load("/nonexistent/vflow/nsq.yaml"); err == nil {
		t.Error("missing file: want error")
	}
}

func TestNSQSetupMissingConfigUsesDefault(t *testing.T) {
	n := new(NSQ)
	if err := n.setup("/nonexistent/vflow/nsq.yaml", testLogger()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer n.producer.Stop()
	if n.config.Server != "localhost:4150" {
		t.Errorf("Server = %q, want default localhost:4150", n.config.Server)
	}
}

func TestNSQSetupAndPublish(t *testing.T) {
	addr, pubs := fakeNSQd(t)
	n := new(NSQ)
	if err := n.setup(writeConfig(t, "server: "+addr+"\n"), testLogger()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer n.producer.Stop()

	ch := make(chan []byte)
	done := make(chan struct{})
	var ec uint64
	go func() {
		n.inputMsg("flows", ch, &ec)
		close(done)
	}()
	ch <- []byte("first")
	ch <- []byte("second")

	for _, want := range []string{"first", "second"} {
		select {
		case got := <-pubs:
			if got.topic != "flows" || got.body != want {
				t.Errorf("published %+v, want topic=flows body=%s", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no publish received for %q", want)
		}
	}
	close(ch)
	<-done
	if ec != 0 {
		t.Errorf("error count = %d, want 0", ec)
	}
}

func TestNSQInputMsgCountsPublishErrors(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	n := new(NSQ)
	if err := n.setup(writeConfig(t, "server: "+addr+"\n"), testLogger()); err != nil {
		t.Fatalf("setup should not dial eagerly: %v", err)
	}
	defer n.producer.Stop()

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
