package main

import "testing"

func TestFitsIPFIXBuffer(t *testing.T) {
	tests := []struct {
		name string
		cap  int
		size int
		want bool
	}{
		{"exact capacity", 1500, 1500, true},
		{"larger capacity", 4096, 1500, true},
		{"smaller capacity", 1024, 1500, false},
		{"nil buffer", 0, 1500, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := make([]byte, 0, tt.cap)
			if got := fitsIPFIXBuffer(b, tt.size); got != tt.want {
				t.Errorf("fitsIPFIXBuffer(cap %d, size %d) = %v, want %v", tt.cap, tt.size, got, tt.want)
			}
		})
	}
}
