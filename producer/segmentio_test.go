package producer

import (
	"bytes"
	"log"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSegmentioLoad(t *testing.T) {
	path := writeConfig(t, `
brokers: [k1:9092, k2:9092]
bootstrap-server: bootstrap:9092
client-id: flows
compression: snappy
max-attempts: 3
queue-size: 10
batch-size: 5
keepalive: 60
connect-timeout: 4
required-acks: 1
pflush: 2
tls-cert: /c.pem
tls-key: /k.pem
ca-file: /ca.pem
verify-ssl: false
`)
	k := new(KafkaSegmentio)
	if err := k.load(path); err != nil {
		t.Fatal(err)
	}
	c := k.config
	if strings.Join(c.Brokers, ",") != "k1:9092,k2:9092" {
		t.Errorf("Brokers = %v", c.Brokers)
	}
	if c.BootstrapServer != "bootstrap:9092" || c.ClientID != "flows" || c.Compression != "snappy" {
		t.Errorf("string fields = %+v", c)
	}
	if c.MaxAttempts != 3 || c.QueueSize != 10 || c.BatchSize != 5 || c.KeepAlive != 60 ||
		c.IOTimeout != 4 || c.RequiredAcks != 1 || c.PeriodicFlush != 2 {
		t.Errorf("int fields = %+v", c)
	}
	if c.TLSCertFile != "/c.pem" || c.TLSKeyFile != "/k.pem" || c.CAFile != "/ca.pem" || c.VerifySSL {
		t.Errorf("tls fields = %+v", c)
	}
}

func TestSegmentioLoadErrors(t *testing.T) {
	k := new(KafkaSegmentio)
	if err := k.load(writeConfig(t, "brokers: [")); err == nil {
		t.Error("invalid yaml: want error")
	}
	if err := k.load("/nonexistent/vflow/segmentio.yaml"); err == nil {
		t.Error("missing file: want error")
	}
}

func TestSegmentioLoadEnv(t *testing.T) {
	t.Setenv("VFLOW_KAFKA_BROKERS", "envbroker:9092")
	t.Setenv("VFLOW_KAFKA_COMPRESSION", "gzip")
	t.Setenv("VFLOW_KAFKA_BATCH_SIZE", "42")
	t.Setenv("VFLOW_KAFKA_VERIFY_SSL", "false")
	t.Setenv("VFLOW_KAFKA_QUEUE_SIZE", "bogus")

	k := &KafkaSegmentio{
		config: KafkaSegmentioConfig{Brokers: []string{"localhost:9092"}, QueueSize: 1024, VerifySSL: true},
		logger: testLogger(),
	}
	k.loadEnv("VFLOW_KAFKA")

	c := k.config
	if len(c.Brokers) != 1 || c.Brokers[0] != "envbroker:9092" {
		t.Errorf("Brokers = %v, want [envbroker:9092]", c.Brokers)
	}
	if c.Compression != "gzip" || c.BatchSize != 42 || c.VerifySSL {
		t.Errorf("config = %+v", c)
	}
	if c.QueueSize != 1024 {
		t.Errorf("QueueSize = %d, want unchanged 1024", c.QueueSize)
	}
}

func TestSegmentioTLSConfig(t *testing.T) {
	t.Run("disabled unless cert, key and CA are all set", func(t *testing.T) {
		certFile, keyFile := writeSelfSignedCert(t)
		k := KafkaSegmentio{
			config: KafkaSegmentioConfig{TLSCertFile: certFile, TLSKeyFile: keyFile},
			logger: testLogger(),
		}
		if tc := k.tlsConfig(); tc != nil {
			t.Errorf("tlsConfig() = %+v, want nil without CA", tc)
		}
	})

	t.Run("loads cert, key and CA", func(t *testing.T) {
		certFile, keyFile := writeSelfSignedCert(t)
		k := KafkaSegmentio{
			config: KafkaSegmentioConfig{
				TLSCertFile: certFile,
				TLSKeyFile:  keyFile,
				CAFile:      certFile,
				VerifySSL:   false,
			},
			logger: testLogger(),
		}
		tc := k.tlsConfig()
		if tc == nil {
			t.Fatal("tlsConfig() = nil, want config")
		}
		if len(tc.Certificates) != 1 || tc.RootCAs == nil {
			t.Errorf("certificates=%d rootCAs=%v", len(tc.Certificates), tc.RootCAs)
		}
		if !tc.InsecureSkipVerify {
			t.Error("VerifySSL=false should set InsecureSkipVerify")
		}
	})
}

func TestSegmentioSetupDefaultsAndCompression(t *testing.T) {
	for name, wantCodec := range map[string]bool{"gzip": true, "lz4": true, "snappy": true, "none": false} {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, "compression: "+name+"\nbootstrap-server: \n")
			k := new(KafkaSegmentio)
			if err := k.setup(path, testLogger()); err != nil {
				t.Fatalf("setup: %v", err)
			}
			if got := k.config.run.CompressionCodec != nil; got != wantCodec {
				t.Errorf("compression codec set = %v, want %v", got, wantCodec)
			}
			if k.config.run.Brokers[0] != "localhost:9092" {
				t.Errorf("Brokers = %v, want default", k.config.run.Brokers)
			}
			if k.config.run.MaxAttempts != 10 || k.config.run.QueueCapacity != 1024 || k.config.run.BatchSize != 256 {
				t.Errorf("writer defaults = %+v", k.config.run)
			}
			if k.config.run.Dialer.TLS != nil {
				t.Error("Dialer.TLS set without TLS files")
			}
		})
	}
}

func TestSegmentioSetupTLSAndBootstrap(t *testing.T) {
	certFile, keyFile := writeSelfSignedCert(t)
	path := writeConfig(t, "bootstrap-server: localhost:9093\n"+
		"tls-cert: "+certFile+"\ntls-key: "+keyFile+"\nca-file: "+certFile+"\n")
	k := new(KafkaSegmentio)
	if err := k.setup(path, testLogger()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if k.config.run.Dialer.TLS == nil {
		t.Error("Dialer.TLS not set from TLS files")
	}
	if len(k.config.run.Brokers) == 0 {
		t.Fatal("bootstrap lookup left no brokers")
	}
	for _, b := range k.config.run.Brokers {
		if !strings.HasSuffix(b, ":9093") {
			t.Errorf("broker %q does not use bootstrap port 9093", b)
		}
	}
}

func TestBootstrapLookup(t *testing.T) {
	brokers, err := bootstrapLookup("localhost:9092")
	if err != nil {
		t.Fatal(err)
	}
	if len(brokers) == 0 {
		t.Fatal("no addresses for localhost")
	}
	for _, b := range brokers {
		host, port, err := net.SplitHostPort(b)
		if err != nil || port != "9092" || net.ParseIP(host) == nil {
			t.Errorf("broker %q: want ip:9092", b)
		}
	}

	if _, err := bootstrapLookup("no-port-here"); err == nil {
		t.Error("endpoint without port: want error")
	}
}

// Unreachable brokers make WriteMessages fail fast with MaxAttempts=1.
func TestSegmentioInputMsgCountsWriteErrors(t *testing.T) {
	k := &KafkaSegmentio{logger: testLogger()}
	k.config = KafkaSegmentioConfig{BatchSize: 1, PeriodicFlush: 60}
	k.config.run.Brokers = []string{closedAddr(t)}
	k.config.run.MaxAttempts = 1
	k.config.run.QueueCapacity = 4
	k.config.run.BatchSize = 1

	ch := make(chan []byte, 3)
	ch <- []byte("a")
	ch <- []byte("b")
	ch <- []byte("c")
	close(ch)

	var ec uint64
	done := make(chan struct{})
	go func() {
		k.inputMsg("flows", ch, &ec)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("inputMsg did not return")
	}
	if ec != 3 {
		t.Errorf("error count = %d, want 3", ec)
	}
}

// flushSignal closes ch on the first log line that reports a failed write.
type flushSignal struct {
	ch   chan struct{}
	once sync.Once
}

func (f *flushSignal) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("error writing to kafka")) {
		f.once.Do(func() { close(f.ch) })
	}
	return len(p), nil
}

// A batch below BatchSize is only written when the periodic flush timer fires.
func TestSegmentioInputMsgPeriodicFlush(t *testing.T) {
	sig := &flushSignal{ch: make(chan struct{})}
	k := &KafkaSegmentio{logger: log.New(sig, "", 0)}
	k.config = KafkaSegmentioConfig{BatchSize: 100, PeriodicFlush: 1}
	k.config.run.Brokers = []string{closedAddr(t)}
	k.config.run.MaxAttempts = 1
	k.config.run.QueueCapacity = 4
	k.config.run.BatchSize = 100

	ch := make(chan []byte, 1)
	ch <- []byte("only")
	var ec uint64
	done := make(chan struct{})
	go func() {
		k.inputMsg("flows", ch, &ec)
		close(done)
	}()

	select {
	case <-sig.ch:
	case <-time.After(10 * time.Second):
		t.Fatal("periodic flush did not write the pending message")
	}
	close(ch)
	<-done
	if ec != 1 {
		t.Errorf("error count = %d, want 1", ec)
	}
}
