package store

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// parseLines turns line protocol into a map of "measurement,tags" -> value.
func parseLines(t *testing.T, body string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	for line := range strings.SplitSeq(strings.TrimSuffix(body, "\n"), "\n") {
		i := strings.LastIndex(line, " value=")
		if i < 0 {
			t.Fatalf("malformed line %q", line)
		}
		v, err := strconv.ParseInt(line[i+len(" value="):], 10, 64)
		if err != nil {
			t.Fatalf("bad value in %q: %v", line, err)
		}
		if _, dup := out[line[:i]]; dup {
			t.Fatalf("duplicate series %q", line[:i])
		}
		out[line[:i]] = v
	}
	return out
}

func TestInfluxDBNetflowPayload(t *testing.T) {
	host := "store-unit-influx-netflow"
	now := time.Now().Unix()
	seedLastFlow(t, host, sampleFlow(7, now-10, 100, 50, 1))
	vflow := fakeVFlow(t, sampleFlow(7, 0, 300, 150, 3), Sys{})
	sink, reqs := fakeSink(t, http.StatusNoContent, "")

	if err := (InfluxDB{API: sink.URL, DB: "vflow", VHost: vflow.URL}).Netflow(host); err != nil {
		t.Fatal(err)
	}

	req := <-reqs
	if req.path != "/write" || req.query != "db=vflow" || req.contentType != "text/plain" {
		t.Fatalf("request path=%q query=%q content-type=%q", req.path, req.query, req.contentType)
	}

	got := parseLines(t, req.body)
	if len(got) != 25 {
		t.Fatalf("got %d series, want 25:\n%s", len(got), req.body)
	}

	delta := readLastFlow(t, host).Timestamp - (now - 10)
	h := "host=" + host
	checks := map[string]int64{
		fmt.Sprintf("udp.rate,type=ipfix,%s", h):          rate(300, 100, delta),
		fmt.Sprintf("udp.rate,type=sflow,%s", h):          rate(600, 200, delta),
		fmt.Sprintf("udp.rate,type=netflowv5,%s", h):      rate(900, 300, delta),
		fmt.Sprintf("udp.rate,type=netflowv9,%s", h):      rate(1200, 400, delta),
		fmt.Sprintf("decode.rate,type=ipfix,%s", h):       rate(150, 50, delta),
		fmt.Sprintf("decode.rate,type=netflowv9,%s", h):   rate(600, 200, delta),
		fmt.Sprintf("mq.error.rate,type=netflowv5,%s", h): rate(9, 3, delta),
		fmt.Sprintf("workers,type=netflowv9,%s", h):       7,
		fmt.Sprintf("workers,type=ipfix,%s", h):           4,
		fmt.Sprintf("udp.queue,type=ipfix,%s", h):         1,
		fmt.Sprintf("mq.queue,type=sflow,%s", h):          3,
		fmt.Sprintf("udp.mirror.queue,type=ipfix,%s", h):  2,
	}
	for k, want := range checks {
		if v, ok := got[k]; !ok || v != want {
			t.Errorf("series %q = %d (present=%v), want %d", k, v, ok, want)
		}
	}
}

func TestInfluxDBNetflowFirstRunReturnsError(t *testing.T) {
	host := "store-unit-influx-firstrun"
	t.Cleanup(func() { removeLast(host) })
	removeLast(host)

	vflow := fakeVFlow(t, sampleFlow(7, 0, 1, 1, 1), Sys{})
	sink, reqs := fakeSink(t, http.StatusNoContent, "")

	if err := (InfluxDB{API: sink.URL, DB: "vflow", VHost: vflow.URL}).Netflow(host); err == nil {
		t.Fatal("first run should fail (no previous sample)")
	}
	select {
	case r := <-reqs:
		t.Fatalf("nothing should be posted on first run, got %q", r.body)
	default:
	}
}

func TestInfluxDBNetflowWriteError(t *testing.T) {
	host := "store-unit-influx-writeerr"
	now := time.Now().Unix()
	seedLastFlow(t, host, sampleFlow(7, now-10, 1, 1, 1))
	vflow := fakeVFlow(t, sampleFlow(7, 0, 2, 2, 2), Sys{})
	sink, _ := fakeSink(t, http.StatusBadRequest, `{"error":"partial write"}`)

	err := (InfluxDB{API: sink.URL, DB: "vflow", VHost: vflow.URL}).Netflow(host)
	if err == nil || !strings.HasPrefix(err.Error(), "influxdb error: ") || !strings.Contains(err.Error(), "partial write") {
		t.Fatalf("err = %v, want influxdb error carrying the response body", err)
	}
}

func TestInfluxDBSystemPayload(t *testing.T) {
	vflow := fakeVFlow(t, Flow{}, Sys{
		MemHeapAlloc: 11, MemAlloc: 22, MCacheInuse: 33,
		MemTotalAlloc: 44, MemHeapSys: 55, NumGoroutine: 66,
	})
	sink, reqs := fakeSink(t, http.StatusNoContent, "")

	if err := (InfluxDB{API: sink.URL, DB: "vflow", VHost: vflow.URL}).System("sys-host"); err != nil {
		t.Fatal(err)
	}

	req := <-reqs
	if req.query != "db=vflow" {
		t.Errorf("query = %q, want db=vflow", req.query)
	}
	want := map[string]int64{
		"mem.heap.alloc,host=sys-host":  11,
		"mem.alloc,host=sys-host":       22,
		"mcache.inuse,host=sys-host":    33,
		"mem.total.alloc,host=sys-host": 44,
		"mem.heap.sys,host=sys-host":    55,
		"num.goroutine,host=sys-host":   66,
	}
	got := parseLines(t, req.body)
	if len(got) != len(want) {
		t.Fatalf("got %d series, want %d:\n%s", len(got), len(want), req.body)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("series %q = %d, want %d", k, got[k], v)
		}
	}
}

func TestInfluxDBSystemWriteError(t *testing.T) {
	vflow := fakeVFlow(t, Flow{}, Sys{})
	sink, _ := fakeSink(t, http.StatusNotFound, "database not found")

	err := (InfluxDB{API: sink.URL, DB: "missing", VHost: vflow.URL}).System("h")
	if err == nil || err.Error() != "influxdb error: database not found" {
		t.Fatalf("err = %v, want influxdb error with body", err)
	}
}

func TestInfluxDBSystemVFlowDown(t *testing.T) {
	if err := (InfluxDB{API: "http://127.0.0.1:1", DB: "x", VHost: "http://127.0.0.1:1"}).System("h"); err == nil {
		t.Fatal("expected error when vflow is unreachable")
	}
}

func TestInfluxDBNetflowVFlowDown(t *testing.T) {
	if err := (InfluxDB{API: "http://127.0.0.1:1", DB: "x", VHost: "http://127.0.0.1:1"}).Netflow("h"); err == nil {
		t.Fatal("expected error when vflow is unreachable")
	}
}
