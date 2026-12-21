package store

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

// sampleFlow builds a Flow whose per-service counters are fixed multiples of
// the udp/decoded/mqErr arguments, so tests can check each derived rate.
func sampleFlow(start, ts, udp, decoded, mqErr int64) Flow {
	return Flow{
		StartTime: start,
		Timestamp: ts,
		IPFIX: IPFIX{
			UDPQueue: 1, UDPMirrorQueue: 2, MessageQueue: 3, Workers: 4,
			UDPCount: udp, DecodedCount: decoded, MQErrorCount: mqErr,
		},
		SFlow: SFlow{
			UDPQueue: 1, MessageQueue: 3, Workers: 5,
			UDPCount: udp * 2, DecodedCount: decoded * 2, MQErrorCount: mqErr * 2,
		},
		NetflowV5: NetflowV5{
			UDPQueue: 1, MessageQueue: 3, Workers: 6,
			UDPCount: udp * 3, DecodedCount: decoded * 3, MQErrorCount: mqErr * 3,
		},
		NetflowV9: NetflowV9{
			UDPQueue: 1, MessageQueue: 3, Workers: 7,
			UDPCount: udp * 4, DecodedCount: decoded * 4, MQErrorCount: mqErr * 4,
		},
	}
}

// fakeVFlow serves /flow and /sys the way the vflow stats listener does.
func fakeVFlow(t *testing.T, flow Flow, sys Sys) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/flow", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(flow)
	})
	mux.HandleFunc("/sys", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(sys)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// fakeSink records the body and request of every POST it receives and
// answers with the given status and body.
type sinkReq struct {
	path        string
	query       string
	contentType string
	body        string
}

func fakeSink(t *testing.T, status int, resp string) (*httptest.Server, chan sinkReq) {
	t.Helper()
	reqs := make(chan sinkReq, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		reqs <- sinkReq{r.URL.Path, r.URL.RawQuery, r.Header.Get("Content-Type"), string(body)}
		w.WriteHeader(status)
		w.Write([]byte(resp))
	}))
	t.Cleanup(srv.Close)
	return srv, reqs
}

func lastFlowPath(host string) string {
	return "/tmp/vflow.mon.lastflow." + host
}

// seedLastFlow writes the previous sample that getFlow compares against.
func seedLastFlow(t *testing.T, host string, f Flow) {
	t.Helper()
	b, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lastFlowPath(host), b, 0644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(lastFlowPath(host)) })
}

func readLastFlow(t *testing.T, host string) Flow {
	t.Helper()
	b, err := os.ReadFile(lastFlowPath(host))
	if err != nil {
		t.Fatal(err)
	}
	var f Flow
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestClientGetDecodesJSON(t *testing.T) {
	srv := fakeVFlow(t, Flow{StartTime: 42}, Sys{NumGoroutine: 9})

	var sys Sys
	if err := NewHTTP().Get(srv.URL+"/sys", &sys); err != nil {
		t.Fatal(err)
	}
	if sys.NumGoroutine != 9 {
		t.Errorf("NumGoroutine = %d, want 9", sys.NumGoroutine)
	}
}

func TestClientGetBadJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("not json"))
	}))
	defer srv.Close()

	var sys Sys
	if err := NewHTTP().Get(srv.URL, &sys); err == nil {
		t.Fatal("expected error for non-JSON body")
	}
}

func TestClientGetUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()

	var sys Sys
	if err := NewHTTP().Get(url, &sys); err == nil {
		t.Fatal("expected connection error")
	}
}

func TestClientPostReturnsBody(t *testing.T) {
	srv, reqs := fakeSink(t, http.StatusOK, "pong")

	status, b, err := NewHTTP().Post(srv.URL+"/x", "text/plain", "payload")
	if err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK {
		t.Errorf("status = %d, want 200", status)
	}
	if string(b) != "pong" {
		t.Errorf("body = %q, want pong", b)
	}
	r := <-reqs
	if r.body != "payload" || r.contentType != "text/plain" || r.path != "/x" {
		t.Errorf("sink got %+v", r)
	}
}

func TestClientPostUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()

	if _, _, err := NewHTTP().Post(url, "text/plain", "x"); err == nil {
		t.Fatal("expected connection error")
	}
}

func TestGetFlowFirstRunSeedsFile(t *testing.T) {
	host := "store-unit-first-run"
	t.Cleanup(func() { os.Remove(lastFlowPath(host)) })
	os.Remove(lastFlowPath(host))

	srv := fakeVFlow(t, sampleFlow(7, 0, 10, 10, 1), Sys{})

	flow, last, err := getFlow(srv.URL, host)
	if err == nil {
		t.Fatal("first run should report an error so the caller skips this sample")
	}
	if flow != nil || last != nil {
		t.Errorf("first run returned flow=%v last=%v, want nils", flow, last)
	}

	seeded := readLastFlow(t, host)
	if seeded.StartTime != 7 || seeded.IPFIX.UDPCount != 10 || seeded.Timestamp == 0 {
		t.Errorf("seeded file = %+v", seeded)
	}
}

func TestGetFlowReturnsCurrentAndPrevious(t *testing.T) {
	host := "store-unit-prev"
	now := time.Now().Unix()
	seedLastFlow(t, host, sampleFlow(7, now-10, 100, 50, 1))

	srv := fakeVFlow(t, sampleFlow(7, 0, 300, 150, 1), Sys{})

	flow, last, err := getFlow(srv.URL, host)
	if err != nil {
		t.Fatal(err)
	}
	if flow.IPFIX.UDPCount != 300 || last.IPFIX.UDPCount != 100 {
		t.Errorf("udp counts flow=%d last=%d, want 300/100", flow.IPFIX.UDPCount, last.IPFIX.UDPCount)
	}
	if flow.Timestamp < now {
		t.Errorf("flow.Timestamp = %d, expected a fresh timestamp >= %d", flow.Timestamp, now)
	}
	if last.Timestamp != now-10 {
		t.Errorf("last.Timestamp = %d, want %d", last.Timestamp, now-10)
	}
	// the new sample replaces the stored one for the next run
	if stored := readLastFlow(t, host); stored.IPFIX.UDPCount != 300 {
		t.Errorf("stored udp count = %d, want 300", stored.IPFIX.UDPCount)
	}
}

func TestGetFlowCorruptLastFile(t *testing.T) {
	host := "store-unit-corrupt"
	if err := os.WriteFile(lastFlowPath(host), []byte("{garbage"), 0644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(lastFlowPath(host)) })

	srv := fakeVFlow(t, sampleFlow(7, 0, 1, 1, 1), Sys{})
	if _, _, err := getFlow(srv.URL, host); err == nil {
		t.Fatal("expected error for corrupt last-flow file")
	}
}

func TestGetFlowBadVFlowResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("<html>"))
	}))
	defer srv.Close()

	if _, _, err := getFlow(srv.URL, "store-unit-badresp"); err == nil {
		t.Fatal("expected decode error for a non-JSON /flow response")
	}
}

func TestAbs(t *testing.T) {
	for _, tc := range []struct{ in, want int64 }{{0, 0}, {1, 1}, {123456, 123456}} {
		if got := abs(tc.in); got != tc.want {
			t.Errorf("abs(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

// rate is the value the store computes for a counter over delta seconds.
func rate(cur, prev, delta int64) int64 {
	return (cur - prev) / delta
}
