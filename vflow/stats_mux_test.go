package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStatsMuxJSONOptIn(t *testing.T) {
	tests := []struct {
		name     string
		jsonAPI  bool
		path     string
		wantCode int
	}{
		{"metrics always served", false, "/metrics", http.StatusOK},
		{"flow hidden by default", false, "/flow", http.StatusNotFound},
		{"sys hidden by default", false, "/sys", http.StatusNotFound},
		{"flow served when enabled", true, "/flow", http.StatusOK},
		{"sys served when enabled", true, "/sys", http.StatusOK},
		{"metrics still served when enabled", true, "/metrics", http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(newStatsMux([]proto{&SFlow{}}, tt.jsonAPI))
			defer srv.Close()
			resp, err := http.Get(srv.URL + tt.path)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tt.wantCode {
				t.Errorf("GET %s = %d, want %d", tt.path, resp.StatusCode, tt.wantCode)
			}
		})
	}
}
