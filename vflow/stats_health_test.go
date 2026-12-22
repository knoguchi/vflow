package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// resetBound clears the readiness state and returns a function that restores the
// collector flags the test changes.
func resetBound(t *testing.T) {
	t.Helper()
	boundMu.Lock()
	bound = map[string]bool{}
	boundMu.Unlock()

	saved := opts
	t.Cleanup(func() { opts = saved })
	opts.SFlowEnabled = false
	opts.IPFIXEnabled = false
	opts.NetflowV5Enabled = false
	opts.NetflowV9Enabled = false
}

func get(t *testing.T, srv *httptest.Server, path string) (int, string) {
	t.Helper()
	resp, err := http.Get(srv.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestHealthzAlwaysOK(t *testing.T) {
	resetBound(t)
	opts.SFlowEnabled = true
	srv := httptest.NewServer(newStatsMux(nil, false))
	defer srv.Close()

	if code, _ := get(t, srv, "/healthz"); code != http.StatusOK {
		t.Errorf("/healthz = %d, want 200", code)
	}
}

func TestReadyzWithNoCollectorsEnabled(t *testing.T) {
	resetBound(t)
	srv := httptest.NewServer(newStatsMux(nil, false))
	defer srv.Close()

	if code, _ := get(t, srv, "/readyz"); code != http.StatusOK {
		t.Errorf("/readyz with all collectors disabled = %d, want 200", code)
	}
}

func TestReadyzWaitsForEnabledCollector(t *testing.T) {
	resetBound(t)
	opts.SFlowEnabled = true
	opts.IPFIXEnabled = true
	srv := httptest.NewServer(newStatsMux(nil, false))
	defer srv.Close()

	code, body := get(t, srv, "/readyz")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before bind = %d, want 503", code)
	}
	if !strings.Contains(body, "sflow") || !strings.Contains(body, "ipfix") {
		t.Errorf("/readyz body = %q, want both sflow and ipfix named", body)
	}

	markBound("sflow")
	code, body = get(t, srv, "/readyz")
	if code != http.StatusServiceUnavailable || strings.Contains(body, "sflow") {
		t.Errorf("after sflow bind: %d %q, want 503 naming only ipfix", code, body)
	}

	markBound("ipfix")
	if code, _ := get(t, srv, "/readyz"); code != http.StatusOK {
		t.Errorf("/readyz after all bound = %d, want 200", code)
	}
}
