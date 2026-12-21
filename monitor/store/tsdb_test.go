package store

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestTSDBNetflowPayload(t *testing.T) {
	host := "store-unit-tsdb-netflow"
	now := time.Now().Unix()
	seedLastFlow(t, host, sampleFlow(7, now-10, 100, 50, 1))
	vflow := fakeVFlow(t, sampleFlow(7, 0, 300, 150, 3), Sys{})
	sink, reqs := fakeSink(t, http.StatusOK, `{"failed":0,"success":8}`)

	tsdb := TSDB{API: sink.URL, VHost: vflow.URL}
	if err := tsdb.Netflow(host); err != nil {
		t.Fatal(err)
	}

	req := <-reqs
	if req.path != "/api/put" || req.contentType != "application/json" {
		t.Fatalf("request path=%q content-type=%q", req.path, req.contentType)
	}

	var dps []TSDBDataPoint
	if err := json.Unmarshal([]byte(req.body), &dps); err != nil {
		t.Fatalf("body is not a datapoint array: %v", err)
	}
	if len(dps) != 8 {
		t.Fatalf("got %d datapoints, want 8", len(dps))
	}

	stored := readLastFlow(t, host)
	delta := stored.Timestamp - (now - 10)
	if delta <= 0 {
		t.Fatalf("delta = %d, want > 0", delta)
	}

	// expected: metric, type, value in the order Netflow emits them
	want := []struct {
		metric, typ string
		value       int64
	}{
		{"udp.rate", "ipfix", rate(300, 100, delta)},
		{"udp.rate", "sflow", rate(600, 200, delta)},
		{"decode.rate", "ipfix", rate(150, 50, delta)},
		{"decode.rate", "sflow", rate(300, 100, delta)},
		{"mq.error.rate", "ipfix", rate(3, 1, delta)},
		{"mq.error.rate", "sflow", rate(6, 2, delta)},
		{"workers", "ipfix", 4},
		{"workers", "sflow", 5},
	}
	for i, w := range want {
		dp := dps[i]
		if dp.Metric != w.metric || dp.Tags.Type != w.typ || dp.Tags.Host != host || dp.Value != w.value {
			t.Errorf("dp[%d] = %+v, want metric=%s type=%s value=%d", i, dp, w.metric, w.typ, w.value)
		}
		if dp.Timestamp < now {
			t.Errorf("dp[%d] timestamp %d is older than test start %d", i, dp.Timestamp, now)
		}
	}
}

func TestTSDBNetflowFirstRunReturnsError(t *testing.T) {
	host := "store-unit-tsdb-firstrun"
	t.Cleanup(func() { removeLast(host) })
	removeLast(host)

	vflow := fakeVFlow(t, sampleFlow(7, 0, 1, 1, 1), Sys{})
	sink, reqs := fakeSink(t, http.StatusOK, `{"failed":0}`)

	if err := (TSDB{API: sink.URL, VHost: vflow.URL}).Netflow(host); err == nil {
		t.Fatal("first run should fail (no previous sample)")
	}
	select {
	case r := <-reqs:
		t.Fatalf("nothing should be posted on first run, got %q", r.body)
	default:
	}
}

func TestTSDBSystemPayload(t *testing.T) {
	vflow := fakeVFlow(t, Flow{}, Sys{
		MemHeapAlloc: 11, MemAlloc: 22, MCacheInuse: 33,
		MemTotalAlloc: 44, MemHeapSys: 55, NumGoroutine: 66,
	})
	sink, reqs := fakeSink(t, http.StatusOK, `{"failed":0,"success":6}`)

	if err := (TSDB{API: sink.URL, VHost: vflow.URL}).System("sys-host"); err != nil {
		t.Fatal(err)
	}

	var dps []TSDBDataPoint
	if err := json.Unmarshal([]byte((<-reqs).body), &dps); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{
		"mem.heap.alloc":  11,
		"mem.alloc":       22,
		"mcache.inuse":    33,
		"mem.total.alloc": 44,
		"mem.heap.sys":    55,
		"num.goroutine":   66,
	}
	if len(dps) != len(want) {
		t.Fatalf("got %d datapoints, want %d", len(dps), len(want))
	}
	for _, dp := range dps {
		if v, ok := want[dp.Metric]; !ok || v != dp.Value {
			t.Errorf("metric %s = %d, want %d (known=%v)", dp.Metric, dp.Value, v, ok)
		}
		if dp.Tags.Host != "sys-host" || dp.Tags.Type != "" {
			t.Errorf("tags = %+v, want host=sys-host and empty type", dp.Tags)
		}
	}
}

func TestTSDBSystemVFlowDown(t *testing.T) {
	vflow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := vflow.URL
	vflow.Close()

	if err := (TSDB{API: "http://127.0.0.1:1", VHost: url}).System("h"); err == nil {
		t.Fatal("expected error when vflow is unreachable")
	}
}

func TestTSDBPutFailedCount(t *testing.T) {
	sink, _ := fakeSink(t, http.StatusBadRequest, `{"failed":1,"success":0}`)

	err := TSDB{API: sink.URL}.put([]TSDBDataPoint{{Metric: "m"}})
	if err == nil || err.Error() != "TSDB error" {
		t.Fatalf("err = %v, want TSDB error", err)
	}
}

func TestTSDBPutSuccess(t *testing.T) {
	sink, reqs := fakeSink(t, http.StatusOK, `{"failed":0,"success":2}`)

	dps := []TSDBDataPoint{
		{Metric: "a", Timestamp: 1, Value: 2, Tags: struct {
			Host string `json:"host"`
			Type string `json:"type"`
		}{Host: "h", Type: "t"}},
		{Metric: "b", Timestamp: 3, Value: 4},
	}
	if err := (TSDB{API: sink.URL}).put(dps); err != nil {
		t.Fatal(err)
	}

	var got []TSDBDataPoint
	if err := json.Unmarshal([]byte((<-reqs).body), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Metric != "a" || got[0].Value != 2 || got[0].Tags.Host != "h" || got[1].Metric != "b" {
		t.Errorf("posted %+v", got)
	}
}

func TestTSDBPutUnreachable(t *testing.T) {
	if err := (TSDB{API: "http://127.0.0.1:1"}).put(nil); err == nil {
		t.Fatal("expected connection error")
	}
}

// put must report a non-JSON error response instead of treating it as success.
func TestTSDBPutNonJSONResponseIsError(t *testing.T) {
	sink, _ := fakeSink(t, http.StatusInternalServerError, "boom")
	if err := (TSDB{API: sink.URL}).put(nil); err == nil {
		t.Fatal("expected error for non-JSON response")
	}
}

func removeLast(host string) {
	os.Remove(lastFlowPath(host))
}

func TestTSDBPutEmptySuccessBodyIsOK(t *testing.T) {
	sink, _ := fakeSink(t, http.StatusNoContent, "")
	if err := (TSDB{API: sink.URL}).put(nil); err != nil {
		t.Errorf("204 with empty body: unexpected error %v", err)
	}
}
