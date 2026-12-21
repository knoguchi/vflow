package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Shopify/sarama"
)

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return &buf
}

// JSON numbers decode as float64, which is what decodeDataSet expects.
func jsonRecord(t *testing.T, agent string, dataSets ...[]dataField) []byte {
	t.Helper()
	b, err := json.Marshal(ipfix{AgentID: agent, DataSets: dataSets})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDecodeDataSetMapsElements(t *testing.T) {
	data := []dataField{
		{I: 8, V: "10.0.0.1"},
		{I: 12, V: "192.168.1.2"},
		{I: 16, V: float64(64512)},
		{I: 17, V: float64(65000)},
		{I: 4, V: float64(6)},
		{I: 999, V: "ignored"},
	}
	got := decodeDataSet(data)
	want := dIPFIXSample{src: "10.0.0.1", dst: "192.168.1.2", srcASN: 64512, dstASN: 65000, proto: 6}
	if got != want {
		t.Errorf("decodeDataSet = %+v, want %+v", got, want)
	}
}

func TestDecodeDataSetIPv6Elements(t *testing.T) {
	// elements 27 and 28 are the IPv6 src/dst addresses
	got := decodeDataSet([]dataField{{I: 27, V: "2001:db8::1"}, {I: 28, V: "2001:db8::2"}})
	if got.src != "2001:db8::1" || got.dst != "2001:db8::2" {
		t.Errorf("ipv6 mapping = %+v", got)
	}
}

func TestDecodeDataSetEmpty(t *testing.T) {
	if got := decodeDataSet(nil); got != (dIPFIXSample{}) {
		t.Errorf("empty data set = %+v, want zero value", got)
	}
}

func TestHandleMessageForwardsRecord(t *testing.T) {
	ch := make(chan ipfix, 1)
	raw := jsonRecord(t, "agent-7", []dataField{{I: 8, V: "10.0.0.1"}})

	handleMessage(raw, ch)

	got := <-ch
	if got.AgentID != "agent-7" || len(got.DataSets) != 1 || got.DataSets[0][0].V != "10.0.0.1" {
		t.Errorf("forwarded %+v", got)
	}
}

func TestHandleMessageBadJSONDropped(t *testing.T) {
	buf := captureLog(t)
	ch := make(chan ipfix, 1)

	handleMessage([]byte("{nope"), ch)

	if len(ch) != 0 {
		t.Errorf("bad record was forwarded")
	}
	if !strings.Contains(buf.String(), "invalid character") {
		t.Errorf("decode error not logged: %q", buf.String())
	}
}

type fakeSource struct {
	msgs   chan *sarama.ConsumerMessage
	mu     sync.Mutex
	marked int
}

func newFakeSource() *fakeSource {
	return &fakeSource{msgs: make(chan *sarama.ConsumerMessage, 10)}
}

func (f *fakeSource) Messages() <-chan *sarama.ConsumerMessage { return f.msgs }

func (f *fakeSource) MarkOffset(msg *sarama.ConsumerMessage, metadata string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked++
}

func (f *fakeSource) markedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.marked
}

type closingSource struct {
	*fakeSource
	closed chan struct{}
}

func (c closingSource) Close() error {
	close(c.closed)
	return nil
}

func TestConsumeForwardsAndMarksAllMessages(t *testing.T) {
	captureLog(t)
	src := newFakeSource()
	ch := make(chan ipfix, 10)

	src.msgs <- &sarama.ConsumerMessage{Value: jsonRecord(t, "a", []dataField{{I: 4, V: float64(17)}})}
	src.msgs <- &sarama.ConsumerMessage{Value: []byte("garbage")}
	src.msgs <- &sarama.ConsumerMessage{Value: jsonRecord(t, "b")}
	close(src.msgs)

	consume(0, src, make(chan time.Time), false, ch)

	if src.markedCount() != 3 {
		t.Errorf("marked %d offsets, want 3 (bad records are still committed)", src.markedCount())
	}
	if len(ch) != 2 {
		t.Fatalf("forwarded %d records, want 2", len(ch))
	}
	if first := <-ch; first.AgentID != "a" {
		t.Errorf("first forwarded agent = %q, want a", first.AgentID)
	}
}

func TestConsumeDebugRateOnTick(t *testing.T) {
	buf := captureLog(t)
	src := newFakeSource()
	ch := make(chan ipfix, 10)
	tick := make(chan time.Time)

	done := make(chan struct{})
	go func() {
		consume(5, src, tick, true, ch)
		close(done)
	}()

	src.msgs <- &sarama.ConsumerMessage{Value: jsonRecord(t, "a")}
	for src.markedCount() < 1 {
		time.Sleep(time.Millisecond)
	}
	tick <- time.Now()
	src.msgs <- &sarama.ConsumerMessage{Value: jsonRecord(t, "b")}
	for src.markedCount() < 2 {
		time.Sleep(time.Millisecond)
	}
	close(src.msgs)
	<-done

	if !strings.Contains(buf.String(), "partition GroupId#5,  rate=0") {
		t.Errorf("debug rate line missing:\n%s", buf.String())
	}
}

func TestRunWorkersConsumesAndClosesEachSource(t *testing.T) {
	captureLog(t)

	const workers = 3
	var (
		mu      sync.Mutex
		sources []closingSource
	)
	open := func() (consumerSource, error) {
		src := closingSource{newFakeSource(), make(chan struct{})}
		src.msgs <- &sarama.ConsumerMessage{Value: jsonRecord(t, "agent")}
		close(src.msgs)
		mu.Lock()
		sources = append(sources, src)
		mu.Unlock()
		return src, nil
	}

	ch := make(chan ipfix, 10)
	runWorkers(workers, open, time.Hour, false, ch)

	mu.Lock()
	defer mu.Unlock()
	if len(sources) != workers {
		t.Fatalf("opened %d consumers, want %d", len(sources), workers)
	}
	for i, s := range sources {
		if s.markedCount() != 1 {
			t.Errorf("source %d marked %d offsets, want 1", i, s.markedCount())
		}
		select {
		case <-s.closed:
		default:
			t.Errorf("source %d was not closed", i)
		}
	}
	if len(ch) != workers {
		t.Errorf("forwarded %d records, want %d", len(ch), workers)
	}
}

func TestFlagDefaults(t *testing.T) {
	want := map[string]string{"broker": "127.0.0.1:9092", "topic": "vflow.ipfix", "debug": "false", "workers": "16"}
	for name, def := range want {
		f := flag.Lookup(name)
		if f == nil {
			t.Errorf("flag %q not registered", name)
			continue
		}
		if f.DefValue != def {
			t.Errorf("flag %q default = %q, want %q", name, f.DefValue, def)
		}
	}
}

type recordingExec struct {
	rows [][]interface{}
	err  error
}

func (r *recordingExec) Exec(args ...interface{}) (sql.Result, error) {
	if r.err != nil {
		return nil, r.err
	}
	r.rows = append(r.rows, args)
	return nil, nil
}

func TestInsertSamplesOneRowPerDataSet(t *testing.T) {
	ch := make(chan ipfix, 2)
	ch <- ipfix{AgentID: "dev1", DataSets: [][]dataField{
		{{I: 8, V: "10.0.0.1"}, {I: 12, V: "10.0.0.2"}, {I: 4, V: float64(17)}},
		{{I: 27, V: "2001:db8::1"}, {I: 28, V: "2001:db8::2"}, {I: 16, V: float64(100)}},
	}}
	ch <- ipfix{AgentID: "dev2", DataSets: [][]dataField{
		{{I: 8, V: "192.0.2.1"}, {I: 17, V: float64(200)}},
	}}

	rec := &recordingExec{}
	if err := insertSamples(rec, ch, 2); err != nil {
		t.Fatal(err)
	}

	if len(rec.rows) != 3 {
		t.Fatalf("inserted %d rows, want 3", len(rec.rows))
	}
	// columns: date, time, device, src, dst, srcASN, dstASN, proto
	r := rec.rows[0]
	if r[2] != "dev1" || r[3] != "10.0.0.1" || r[4] != "10.0.0.2" || r[5] != uint64(0) || r[7] != uint8(17) {
		t.Errorf("row 0 = %#v", r)
	}
	if _, ok := r[0].(time.Time); !ok {
		t.Errorf("row 0 date column is %T, want time.Time", r[0])
	}
	r = rec.rows[1]
	if r[2] != "dev1" || r[3] != "2001:db8::1" || r[4] != "2001:db8::2" || r[5] != uint64(100) {
		t.Errorf("row 1 = %#v", r)
	}
	r = rec.rows[2]
	if r[2] != "dev2" || r[3] != "192.0.2.1" || r[6] != uint64(200) {
		t.Errorf("row 2 = %#v", r)
	}
}

func TestInsertSamplesStopsOnExecError(t *testing.T) {
	ch := make(chan ipfix, 1)
	ch <- ipfix{AgentID: "x", DataSets: [][]dataField{{{I: 8, V: "1.1.1.1"}}}}

	want := errors.New("insert failed")
	if err := insertSamples(&recordingExec{err: want}, ch, 1); err != want {
		t.Fatalf("err = %v, want %v", err, want)
	}
}

func TestInsertSamplesNoDataSets(t *testing.T) {
	ch := make(chan ipfix, 1)
	ch <- ipfix{AgentID: "x"}

	rec := &recordingExec{}
	if err := insertSamples(rec, ch, 1); err != nil || len(rec.rows) != 0 {
		t.Fatalf("err=%v rows=%d, want nil and 0", err, len(rec.rows))
	}
}

func TestBatchSize(t *testing.T) {
	if batchSize != 10000 {
		t.Errorf("batchSize = %d, want 10000", batchSize)
	}
}
