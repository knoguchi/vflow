package main

import (
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EdgeCast/vflow/monitor/store"
)

type capture struct {
	mu     sync.Mutex
	paths  []string
	query  []string
	bodies []string
}

func (c *capture) handler(status int, resp string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.paths = append(c.paths, r.URL.Path)
		c.query = append(c.query, r.URL.RawQuery)
		c.bodies = append(c.bodies, string(b))
		c.mu.Unlock()
		w.WriteHeader(status)
		w.Write([]byte(resp))
	}
}

// fakeVFlow answers /flow and /sys as the vflow stats listener does.
func fakeVFlow(t *testing.T, flow store.Flow) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/flow", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(flow)
	})
	mux.HandleFunc("/sys", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(store.Sys{NumGoroutine: 3})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func seed(t *testing.T, host string, f store.Flow) {
	t.Helper()
	b, _ := json.Marshal(f)
	path := "/tmp/vflow.mon.lastflow." + host
	if err := os.WriteFile(path, b, 0644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(path) })
}

func TestFlagsRegistered(t *testing.T) {
	for _, name := range []string{"db-type", "vflow-host", "influxdb-api-addr", "influxdb-db-name", "tsdb-api-addr", "hostname"} {
		if flag.Lookup(name) == nil {
			t.Errorf("flag %q not registered", name)
		}
	}
}

func TestMainInfluxDB(t *testing.T) {
	host := "monitor-unit-influx"
	now := time.Now().Unix()
	seed(t, host, store.Flow{StartTime: 1, Timestamp: now - 10, IPFIX: store.IPFIX{UDPCount: 100}})

	vflow := fakeVFlow(t, store.Flow{StartTime: 1, IPFIX: store.IPFIX{UDPCount: 200}})

	var c capture
	sink := httptest.NewServer(c.handler(http.StatusNoContent, ""))
	defer sink.Close()

	opts = options{
		DBType:       "influxdb",
		VFlowHost:    vflow.URL,
		InfluxDBAPI:  sink.URL,
		InfluxDBName: "vflow",
		TSDBAPI:      sink.URL,
		Hostname:     host,
	}
	main()

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.paths) != 2 {
		t.Fatalf("got %d posts, want 2 (netflow + system)", len(c.paths))
	}
	for i, p := range c.paths {
		if p != "/write" || c.query[i] != "db=vflow" {
			t.Errorf("post %d path=%q query=%q", i, p, c.query[i])
		}
	}
	if want := "udp.rate,type=ipfix,host=" + host + " value=10"; !strings.Contains(c.bodies[0], want) {
		// 100 counts over a 10 second window
		t.Errorf("netflow body missing %q:\n%s", want, c.bodies[0])
	}
	if !strings.Contains(c.bodies[1], "num.goroutine,host="+host+" value=3") {
		t.Errorf("system body missing num.goroutine:\n%s", c.bodies[1])
	}
}

func TestMainTSDB(t *testing.T) {
	host := "monitor-unit-tsdb"
	now := time.Now().Unix()
	seed(t, host, store.Flow{StartTime: 1, Timestamp: now - 10})

	vflow := fakeVFlow(t, store.Flow{StartTime: 1})

	var c capture
	sink := httptest.NewServer(c.handler(http.StatusOK, `{"failed":0,"success":1}`))
	defer sink.Close()

	opts = options{
		DBType:      "tsdb",
		VFlowHost:   vflow.URL,
		InfluxDBAPI: sink.URL,
		TSDBAPI:     sink.URL,
		Hostname:    host,
	}
	main()

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.paths) != 2 || c.paths[0] != "/api/put" || c.paths[1] != "/api/put" {
		t.Fatalf("paths = %v, want two /api/put posts", c.paths)
	}
}

func TestMainHostnameDefaultAndErrorsLogged(t *testing.T) {
	// vflow is down: both Netflow and System fail, main logs and returns.
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	downURL := down.URL
	down.Close()

	opts = options{
		DBType:       "influxdb",
		VFlowHost:    downURL,
		InfluxDBAPI:  "http://127.0.0.1:1",
		InfluxDBName: "vflow",
		Hostname:     "na",
	}
	main()

	if opts.Hostname == "na" {
		t.Errorf("Hostname not replaced with os.Hostname()")
	}
}
