package store

import "testing"

func TestCheckIntervalRejectsNonPositive(t *testing.T) {
	for _, d := range []int64{0, -1} {
		if err := checkInterval(d); err == nil {
			t.Errorf("checkInterval(%d): want error", d)
		}
	}
	if err := checkInterval(1); err != nil {
		t.Errorf("checkInterval(1): unexpected error %v", err)
	}
}
