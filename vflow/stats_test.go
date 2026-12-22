package main

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestStatsSysHandler(t *testing.T) {
	rec := httptest.NewRecorder()
	statsSysHandler(rec, httptest.NewRequest(http.MethodGet, "/sys", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var got struct {
		MemAlloc      uint64
		NumLogicalCPU int
		NumGoroutine  int
		MaxProcs      int
		GoVersion     string
		StartTime     int64
		GCLast        string
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if got.NumLogicalCPU != runtime.NumCPU() {
		t.Errorf("NumLogicalCPU = %d, want %d", got.NumLogicalCPU, runtime.NumCPU())
	}
	if got.MaxProcs != runtime.GOMAXPROCS(-1) {
		t.Errorf("MaxProcs = %d, want %d", got.MaxProcs, runtime.GOMAXPROCS(-1))
	}
	if got.GoVersion != runtime.Version() {
		t.Errorf("GoVersion = %q, want %q", got.GoVersion, runtime.Version())
	}
	if got.StartTime != startTime || got.StartTime == 0 {
		t.Errorf("StartTime = %d, want %d", got.StartTime, startTime)
	}
	if got.MemAlloc == 0 || got.NumGoroutine < 1 {
		t.Errorf("runtime stats look empty: %+v", got)
	}
}

func TestStatsFlowHandlerReportsEveryProtocol(t *testing.T) {
	protos := []proto{
		&IPFIX{stats: IPFIXStats{UDPCount: 11, DecodedCount: 12, MQErrorCount: 13, Workers: 14}},
		&SFlow{stats: SFlowStats{UDPCount: 21, DecodedCount: 22}},
		&NetflowV5{stats: NetflowV5Stats{UDPCount: 31, Workers: 32}},
		&NetflowV9{stats: NetflowV9Stats{UDPCount: 41, MQErrorCount: 42}},
	}

	rec := httptest.NewRecorder()
	statsFlowHandler(protos)(rec, httptest.NewRequest(http.MethodGet, "/flow", nil))

	var got rest
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON %q: %v", rec.Body.String(), err)
	}
	if got.StartTime != startTime {
		t.Errorf("StartTime = %d, want %d", got.StartTime, startTime)
	}
	if got.IPFIX == nil || got.IPFIX.UDPCount != 11 || got.IPFIX.DecodedCount != 12 || got.IPFIX.MQErrorCount != 13 || got.IPFIX.Workers != 14 {
		t.Errorf("IPFIX = %+v", got.IPFIX)
	}
	if got.SFlow == nil || got.SFlow.UDPCount != 21 || got.SFlow.DecodedCount != 22 {
		t.Errorf("SFlow = %+v", got.SFlow)
	}
	if got.NetflowV5 == nil || got.NetflowV5.UDPCount != 31 || got.NetflowV5.Workers != 32 {
		t.Errorf("NetflowV5 = %+v", got.NetflowV5)
	}
	if got.NetflowV9 == nil || got.NetflowV9.UDPCount != 41 || got.NetflowV9.MQErrorCount != 42 {
		t.Errorf("NetflowV9 = %+v", got.NetflowV9)
	}
}

func TestStatsFlowHandlerNoProtos(t *testing.T) {
	rec := httptest.NewRecorder()
	statsFlowHandler(nil)(rec, httptest.NewRequest(http.MethodGet, "/flow", nil))

	var got rest
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.IPFIX != nil || got.SFlow != nil || got.NetflowV5 != nil || got.NetflowV9 != nil {
		t.Errorf("no protocols registered but got %+v", got)
	}
}

func TestNewStatsMuxRoutes(t *testing.T) {
	srv := httptest.NewServer(newStatsMux([]proto{&SFlow{stats: SFlowStats{UDPCount: 9}}}, true))
	defer srv.Close()

	for _, path := range []string{"/sys", "/flow"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !json.Valid(body) {
			t.Errorf("%s: status %d body %q", path, resp.StatusCode, body)
		}
	}

	resp, err := http.Get(srv.URL + "/nope")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown path status = %d, want 404", resp.StatusCode)
	}
}

func TestStatsExposeDisabledReturns(t *testing.T) {
	// StatsEnabled is false in TestMain, so this must return without listening
	statsExpose([]proto{&SFlow{}})
}

// Runs after the disabled test: it switches the stats options on for the rest
// of the binary, and the server it starts never stops.
func TestStatsExposeRestServesOverHTTP(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	opts.StatsEnabled = true
	opts.StatsJSON = true
	opts.StatsHTTPAddr = "127.0.0.1"
	opts.StatsHTTPPort = strconv.Itoa(port)

	protos := []proto{&SFlow{stats: SFlowStats{UDPCount: 77}}}
	go statsExpose(protos)

	url := "http://127.0.0.1:" + strconv.Itoa(port)
	var body []byte
	waitFor(t, "stats http server", func() bool {
		resp, err := http.Get(url + "/flow")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body, _ = io.ReadAll(resp.Body)
		return resp.StatusCode == http.StatusOK
	})

	var got rest
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("invalid /flow JSON: %v", err)
	}
	if got.SFlow == nil || got.SFlow.UDPCount != 77 {
		t.Errorf("SFlow over HTTP = %+v, want UDPCount 77", got.SFlow)
	}

	resp, err := http.Get(url + "/sys")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/sys status = %d", resp.StatusCode)
	}
}

// Each collector registers a Prometheus metric named after its protocol.
// Registration is global, so every collector is exercised exactly once here.
func TestPrometheusCollectors(t *testing.T) {
	ipfix := &IPFIX{stats: IPFIXStats{UDPCount: 1, DecodedCount: 2, MQErrorCount: 3, Workers: 4, UDPMirrorQueue: 0}}
	sflow := &SFlow{stats: SFlowStats{UDPCount: 5, DecodedCount: 6, MQErrorCount: 7, Workers: 8}}
	nf5 := &NetflowV5{stats: NetflowV5Stats{UDPCount: 9, DecodedCount: 10, MQErrorCount: 11, Workers: 12}}
	nf9 := &NetflowV9{stats: NetflowV9Stats{UDPCount: 13, DecodedCount: 14, MQErrorCount: 15, Workers: 16}}

	for _, p := range []proto{ipfix, sflow, nf5, nf9} {
		promCounterDecoded(p)
		promCounterMQError(p)
		promCounterUDP(p)
		promGaugeMessageQueue(p)
		promGaugeUDPQueue(p)
		promGaugeWorkers(p)
		promGaugeUDPMirrorQueue(p)
	}

	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]float64{}
	for _, mf := range mfs {
		name := mf.GetName()
		if !strings.HasPrefix(name, "vflow_") {
			continue
		}
		for _, m := range mf.GetMetric() {
			if m.GetCounter() != nil {
				values[name] = m.GetCounter().GetValue()
			} else if m.GetGauge() != nil {
				values[name] = m.GetGauge().GetValue()
			}
		}
	}

	want := map[string]float64{
		"vflow_ipfix_udp_packets":         1,
		"vflow_ipfix_decoded_packets":     2,
		"vflow_ipfix_mq_error":            3,
		"vflow_ipfix_workers":             4,
		"vflow_sflow_udp_packets":         5,
		"vflow_sflow_decoded_packets":     6,
		"vflow_sflow_mq_error":            7,
		"vflow_sflow_workers":             8,
		"vflow_netflowv5_udp_packets":     9,
		"vflow_netflowv5_decoded_packets": 10,
		"vflow_netflowv5_mq_error":        11,
		"vflow_netflowv5_workers":         12,
		"vflow_netflowv9_udp_packets":     13,
		"vflow_netflowv9_decoded_packets": 14,
		"vflow_netflowv9_mq_error":        15,
		"vflow_netflowv9_workers":         16,
		// the mirror queue depends on earlier mirror tests, so compare with the live length
		"vflow_ipfix_udp_mirror_queue": float64(len(ipfixMCh)),
	}
	for name, v := range want {
		got, ok := values[name]
		if !ok {
			t.Errorf("metric %s not exposed", name)
			continue
		}
		if got != v {
			t.Errorf("%s = %v, want %v", name, got, v)
		}
	}
	for _, name := range []string{"vflow_ipfix_udp_queue", "vflow_netflowv5_message_queue", "vflow_sflow_udp_queue"} {
		if _, ok := values[name]; !ok {
			t.Errorf("metric %s not exposed", name)
		}
	}
}

// the atomic counters on a listener are visible through status()
func TestSFlowStatusReadsAtomics(t *testing.T) {
	s := &SFlow{}
	atomic.AddUint64(&s.stats.UDPCount, 3)
	atomic.AddUint64(&s.stats.DecodedCount, 2)
	atomic.AddInt32(&s.stats.Workers, 5)
	st := s.status()
	if st.UDPCount != 3 || st.DecodedCount != 2 || st.Workers != 5 {
		t.Errorf("status = %+v", st)
	}
}
