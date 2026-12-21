package hammer

import "testing"

// Constructing metrics more than once must not panic on duplicate registration,
// and must return the same instance.
func TestMetricsConstructedOnce(t *testing.T) {
	if a, b := NewMetricsIPFIX(), NewMetricsIPFIX(); a != b {
		t.Error("NewMetricsIPFIX returned different instances")
	}
	if a, b := NewMetricsSFlow(), NewMetricsSFlow(); a != b {
		t.Error("NewMetricsSFlow returned different instances")
	}
}
