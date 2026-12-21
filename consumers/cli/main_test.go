package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Shopify/sarama"
)

// captureLog redirects the standard logger into a buffer for the duration of the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return &buf
}

func record(dataSets ...[]dataField) []byte {
	b, _ := json.Marshal(ipfix{AgentID: "agent-1", DataSets: dataSets})
	return b
}

func TestMatchDataSetsSelectsMatchingValue(t *testing.T) {
	raw := record(
		[]dataField{{I: 8, V: "10.0.0.1"}, {I: 12, V: "8.8.8.8"}},
		[]dataField{{I: 8, V: "10.0.0.2"}, {I: 12, V: "1.1.1.1"}},
		[]dataField{{I: 12, V: "8.8.8.8"}},
	)

	got := matchDataSets(raw, 12, "8.8.8.8")
	if len(got) != 2 {
		t.Fatalf("matched %d data sets, want 2: %+v", len(got), got)
	}
	if got[0][0].V != "10.0.0.1" || got[1][0].I != 12 {
		t.Errorf("unexpected matches %+v", got)
	}
}

func TestMatchDataSetsWrongIDOrValue(t *testing.T) {
	raw := record([]dataField{{I: 8, V: "8.8.8.8"}})

	if got := matchDataSets(raw, 12, "8.8.8.8"); len(got) != 0 {
		t.Errorf("element id 8 should not match id 12, got %+v", got)
	}
	if got := matchDataSets(raw, 8, "9.9.9.9"); len(got) != 0 {
		t.Errorf("value mismatch should not match, got %+v", got)
	}
}

func TestMatchDataSetsCountsEveryMatchingField(t *testing.T) {
	// the original consumer logged a data set once per matching field
	raw := record([]dataField{{I: 12, V: "8.8.8.8"}, {I: 12, V: "8.8.8.8"}})

	if got := matchDataSets(raw, 12, "8.8.8.8"); len(got) != 2 {
		t.Errorf("matched %d, want 2", len(got))
	}
}

func TestMatchDataSetsBadJSON(t *testing.T) {
	buf := captureLog(t)

	if got := matchDataSets([]byte("{not json"), 12, "x"); got != nil {
		t.Errorf("got %+v, want nil", got)
	}
	if !strings.Contains(buf.String(), "invalid character") {
		t.Errorf("decode error not logged: %q", buf.String())
	}
}

type fakeSource struct {
	msgs   chan *sarama.ConsumerMessage
	mu     sync.Mutex
	marked []string
}

func newFakeSource() *fakeSource {
	return &fakeSource{msgs: make(chan *sarama.ConsumerMessage, 10)}
}

func (f *fakeSource) Messages() <-chan *sarama.ConsumerMessage { return f.msgs }

func (f *fakeSource) MarkOffset(msg *sarama.ConsumerMessage, metadata string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, string(msg.Value))
}

func (f *fakeSource) markedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.marked)
}

func TestConsumeLogsMatchesAndMarksEveryMessage(t *testing.T) {
	buf := captureLog(t)
	src := newFakeSource()
	tick := make(chan time.Time)

	hit := record([]dataField{{I: 12, V: "8.8.8.8"}})
	miss := record([]dataField{{I: 12, V: "1.1.1.1"}})
	src.msgs <- &sarama.ConsumerMessage{Value: hit}
	src.msgs <- &sarama.ConsumerMessage{Value: miss}
	src.msgs <- &sarama.ConsumerMessage{Value: []byte("garbage")}
	close(src.msgs)

	consume(0, src, tick, false, 12, "8.8.8.8")

	if n := src.markedCount(); n != 3 {
		t.Errorf("marked %d offsets, want 3", n)
	}
	out := buf.String()
	if n := strings.Count(out, "[]main.dataField{"); n != 1 {
		t.Errorf("logged %d data sets, want 1:\n%s", n, out)
	}
	if !strings.Contains(out, `V:"8.8.8.8"`) {
		t.Errorf("matching value not in log:\n%s", out)
	}
	if strings.Contains(out, "1.1.1.1") {
		t.Errorf("non-matching record was logged:\n%s", out)
	}
	if !strings.Contains(out, "invalid character") {
		t.Errorf("decode error for garbage not logged:\n%s", out)
	}
}

func TestConsumeDebugRateOnTick(t *testing.T) {
	buf := captureLog(t)
	src := newFakeSource()
	tick := make(chan time.Time)

	done := make(chan struct{})
	go func() {
		consume(3, src, tick, true, 12, "x")
		close(done)
	}()

	src.msgs <- &sarama.ConsumerMessage{Value: []byte(`{}`)}
	// wait until the message has been marked so the tick sees count=1
	for src.markedCount() < 1 {
		time.Sleep(time.Millisecond)
	}
	tick <- time.Now()
	// the tick handler runs before the next select, so one more message
	// synchronises with it
	src.msgs <- &sarama.ConsumerMessage{Value: []byte(`{}`)}
	for src.markedCount() < 2 {
		time.Sleep(time.Millisecond)
	}
	close(src.msgs)
	<-done

	if !strings.Contains(buf.String(), "partition GroupId#3,  rate=0") {
		t.Errorf("debug rate line missing:\n%s", buf.String())
	}
}

func TestConsumeNoDebugNoRateLine(t *testing.T) {
	buf := captureLog(t)
	src := newFakeSource()
	tick := make(chan time.Time, 1)

	tick <- time.Now()
	close(src.msgs)
	consume(0, src, tick, false, 12, "x")

	if strings.Contains(buf.String(), "rate=") {
		t.Errorf("rate logged with debug off:\n%s", buf.String())
	}
}

func TestFlagDefaults(t *testing.T) {
	want := map[string]string{
		"broker":  "127.0.0.1:9092",
		"topic":   "vflow.ipfix",
		"value":   "8.8.8.8",
		"id":      "12",
		"workers": "16",
		"debug":   "false",
	}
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

type closingSource struct {
	*fakeSource
	closed chan struct{}
}

func (c closingSource) Close() error {
	close(c.closed)
	return nil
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
		src.msgs <- &sarama.ConsumerMessage{Value: record([]dataField{{I: 12, V: "8.8.8.8"}})}
		close(src.msgs)
		mu.Lock()
		sources = append(sources, src)
		mu.Unlock()
		return src, nil
	}

	runWorkers(workers, open, time.Hour, false, 12, "8.8.8.8")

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
}
