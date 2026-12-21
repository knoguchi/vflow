package producer

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

const saramaTopic = "flows"

func TestSaramaLoad(t *testing.T) {
	path := writeConfig(t, `
brokers: [a:9092, b:9092]
compression: gzip
retry-max: 4
request-size-max: 2048
retry-backoff: 50
tls-enabled: true
tls-cert: /c.pem
tls-key: /k.pem
ca-file: /ca.pem
tls-skip-verify: false
sasl-username: user
sasl-password: pass
`)
	k := new(KafkaSarama)
	if err := k.load(path); err != nil {
		t.Fatal(err)
	}
	want := KafkaSaramaConfig{
		Brokers:        []string{"a:9092", "b:9092"},
		Compression:    "gzip",
		RetryMax:       4,
		RequestSizeMax: 2048,
		RetryBackoff:   50,
		TLSEnabled:     true,
		TLSCertFile:    "/c.pem",
		TLSKeyFile:     "/k.pem",
		CAFile:         "/ca.pem",
		TLSSkipVerify:  false,
		SASLUsername:   "user",
		SASLPassword:   "pass",
	}
	if strings.Join(k.config.Brokers, ",") != strings.Join(want.Brokers, ",") {
		t.Errorf("Brokers = %v, want %v", k.config.Brokers, want.Brokers)
	}
	if k.config.RetryBackoff != want.RetryBackoff || k.config.SASLPassword != want.SASLPassword ||
		k.config.CAFile != want.CAFile || k.config.TLSSkipVerify != want.TLSSkipVerify ||
		k.config.RequestSizeMax != want.RequestSizeMax || k.config.TLSEnabled != want.TLSEnabled {
		t.Errorf("config = %+v, want %+v", k.config, want)
	}
}

func TestSaramaLoadErrors(t *testing.T) {
	k := new(KafkaSarama)
	if err := k.load(writeConfig(t, "brokers: [")); err == nil {
		t.Error("invalid yaml: want error")
	}
	if err := k.load("/nonexistent/vflow/sarama.yaml"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing file: err = %v, want ErrNotExist", err)
	}
}

func TestSaramaLoadEnv(t *testing.T) {
	t.Setenv("VFLOW_KAFKA_BROKERS", "kafka1:9092")
	t.Setenv("VFLOW_KAFKA_COMPRESSION", "lz4")
	t.Setenv("VFLOW_KAFKA_RETRY_MAX", "9")
	t.Setenv("VFLOW_KAFKA_TLS_ENABLED", "true")
	t.Setenv("VFLOW_KAFKA_SASL_USERNAME", "envuser")
	t.Setenv("VFLOW_KAFKA_REQUEST_SIZE_MAX", "not-a-number")
	t.Setenv("VFLOW_KAFKA_TLS_SKIP_VERIFY", "maybe")

	k := &KafkaSarama{
		config: KafkaSaramaConfig{
			Brokers:        []string{"localhost:9092"},
			RetryMax:       2,
			RequestSizeMax: 1000,
			TLSSkipVerify:  true,
		},
		logger: testLogger(),
	}
	k.loadEnv("VFLOW_KAFKA")

	c := k.config
	if len(c.Brokers) != 1 || c.Brokers[0] != "kafka1:9092" {
		t.Errorf("Brokers = %v, want [kafka1:9092]", c.Brokers)
	}
	if c.Compression != "lz4" {
		t.Errorf("Compression = %q, want lz4", c.Compression)
	}
	if c.RetryMax != 9 {
		t.Errorf("RetryMax = %d, want 9", c.RetryMax)
	}
	if !c.TLSEnabled {
		t.Error("TLSEnabled = false, want true")
	}
	if c.SASLUsername != "envuser" {
		t.Errorf("SASLUsername = %q, want envuser", c.SASLUsername)
	}
	// unparsable values keep their previous setting
	if c.RequestSizeMax != 1000 {
		t.Errorf("RequestSizeMax = %d, want unchanged 1000", c.RequestSizeMax)
	}
	if !c.TLSSkipVerify {
		t.Error("TLSSkipVerify changed by unparsable bool")
	}
}

// writeSelfSignedCert writes a PEM certificate and key into a temp dir.
func writeSelfSignedCert(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "vflow-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestSaramaTLSConfig(t *testing.T) {
	t.Run("disabled when no files set", func(t *testing.T) {
		k := KafkaSarama{logger: testLogger()}
		if tc := k.tlsConfig(); tc != nil {
			t.Errorf("tlsConfig() = %+v, want nil", tc)
		}
	})

	t.Run("loads cert, key and CA", func(t *testing.T) {
		certFile, keyFile := writeSelfSignedCert(t)
		k := KafkaSarama{
			config: KafkaSaramaConfig{
				TLSCertFile:   certFile,
				TLSKeyFile:    keyFile,
				CAFile:        certFile,
				TLSSkipVerify: true,
			},
			logger: testLogger(),
		}
		tc := k.tlsConfig()
		if tc == nil {
			t.Fatal("tlsConfig() = nil, want config")
		}
		if len(tc.Certificates) != 1 {
			t.Errorf("Certificates = %d, want 1", len(tc.Certificates))
		}
		if tc.RootCAs == nil {
			t.Error("RootCAs = nil, want pool")
		}
		if !tc.InsecureSkipVerify {
			t.Error("InsecureSkipVerify = false, want true")
		}
	})
}

func TestSaramaSetupFailsWithoutBroker(t *testing.T) {
	path := writeConfig(t, "brokers: ["+closedAddr(t)+"]\n"+
		"compression: snappy\ntls-enabled: true\nsasl-username: u\nsasl-password: p\n")
	k := new(KafkaSarama)
	if err := k.setup(path, testLogger()); err == nil {
		t.Error("setup against refused broker: want error")
	}
}

// newFakeKafka starts a sarama mock broker that answers version and metadata
// requests for saramaTopic and accepts produce requests.
func newFakeKafka(t *testing.T) *sarama.MockBroker {
	t.Helper()
	broker := sarama.NewMockBroker(t, 1)
	t.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t).SetApiKeys([]sarama.ApiVersionsResponseKey{
			{ApiKey: 0, MinVersion: 0, MaxVersion: 8},  // Produce
			{ApiKey: 3, MinVersion: 0, MaxVersion: 11}, // Metadata
			{ApiKey: 18, MinVersion: 0, MaxVersion: 3}, // ApiVersions
		}),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()).
			SetLeader(saramaTopic, 0, broker.BrokerID()).
			SetLeader(saramaTopic, 1, broker.BrokerID()),
		"ProduceRequest": sarama.NewMockProduceResponse(t).
			SetError(saramaTopic, 0, sarama.ErrNoError).
			SetError(saramaTopic, 1, sarama.ErrNoError),
	})
	return broker
}

func TestSaramaSetupAndPublishToFakeBroker(t *testing.T) {
	broker := newFakeKafka(t)
	path := writeConfig(t, "brokers: ["+broker.Addr()+"]\ncompression: gzip\nretry-max: 1\nretry-backoff: 1\n")

	k := new(KafkaSarama)
	if err := k.setup(path, testLogger()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if k.config.RetryMax != 1 || k.config.Compression != "gzip" {
		t.Errorf("config = %+v", k.config)
	}

	ch := make(chan []byte)
	done := make(chan struct{})
	var ec uint64
	go func() {
		k.inputMsg(saramaTopic, ch, &ec)
		close(done)
	}()
	for _, m := range []string{"one", "two"} {
		ch <- []byte(m)
	}
	close(ch)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("inputMsg did not return after channel close")
	}
	if ec != 0 {
		t.Errorf("error count = %d, want 0", ec)
	}
}

func TestSaramaSetupCompressionCodecs(t *testing.T) {
	broker := newFakeKafka(t)
	for _, name := range []string{"gzip", "lz4", "snappy", "unknown"} {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, "brokers: ["+broker.Addr()+"]\ncompression: "+name+"\n")
			k := new(KafkaSarama)
			if err := k.setup(path, testLogger()); err != nil {
				t.Fatalf("setup: %v", err)
			}
			if k.producer == nil {
				t.Error("setup did not create a producer")
			}
			k.producer.Close()
		})
	}
}

// runSaramaInput runs inputMsg against the given mock producer, sends msgs,
// and returns the error count once inputMsg has returned.
func runSaramaInput(t *testing.T, mp *mocks.AsyncProducer, msgs ...string) uint64 {
	t.Helper()
	k := &KafkaSarama{
		config:   KafkaSaramaConfig{Brokers: []string{"unused:9092"}},
		logger:   testLogger(),
		producer: mp,
	}
	ch := make(chan []byte)
	done := make(chan struct{})
	var ec uint64
	go func() {
		k.inputMsg(saramaTopic, ch, &ec)
		close(done)
	}()
	for _, m := range msgs {
		ch <- []byte(m)
	}
	close(ch)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("inputMsg did not return")
	}
	return ec
}

func TestSaramaInputMsgWithMockProducer(t *testing.T) {
	var got []string
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true
	mp := mocks.NewAsyncProducer(t, cfg)
	for range 2 {
		mp.ExpectInputWithCheckerFunctionAndSucceed(func(b []byte) error {
			got = append(got, string(b))
			return nil
		})
	}

	if ec := runSaramaInput(t, mp, "a", "b"); ec != 0 {
		t.Errorf("error count = %d, want 0", ec)
	}
	if strings.Join(got, ",") != "a,b" {
		t.Errorf("published values = %v, want [a b]", got)
	}
}

func TestSaramaInputMsgCountsProducerErrors(t *testing.T) {
	cfg := sarama.NewConfig()
	cfg.ChannelBufferSize = 0
	cfg.Producer.Return.Errors = true
	mp := mocks.NewAsyncProducer(t, cfg)
	mp.ExpectInputAndFail(errors.New("broker down"))

	// The first message fails inside the mock; the second send then selects
	// the Errors case, which is the path under test.
	if ec := runSaramaInput(t, mp, "first", "second"); ec != 1 {
		t.Errorf("error count = %d, want 1", ec)
	}
}
