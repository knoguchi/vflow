package ipfix

import "testing"

func TestMessageHeaderValidate(t *testing.T) {
	tests := []struct {
		name     string
		version  uint16
		length   uint16
		received int
		wantErr  bool
	}{
		{"exact length", 0x000a, 16, 16, false},
		{"trailing bytes accepted", 0x000a, 16, 24, false},
		{"truncated", 0x000a, 32, 16, true},
		{"wrong version", 0x0009, 16, 16, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := MessageHeader{Version: tt.version, Length: tt.length}
			err := h.validate(tt.received)
			if (err != nil) != tt.wantErr {
				t.Errorf("validate(%d) err = %v, wantErr %v", tt.received, err, tt.wantErr)
			}
		})
	}
}
