package packet

import (
	"bytes"
	"testing"
)

// An 802.1Q tag needs 18 bytes: MACs, TPID, TCI and the inner EtherType.
func TestVLANFrameShorterThanTagReturnsError(t *testing.T) {
	for n := 14; n < 18; n++ {
		b := make([]byte, n)
		b[12], b[13] = 0x81, 0x00
		p := NewPacket()
		if _, err := p.Decoder(b, headerProtocolEthernet); err == nil {
			t.Errorf("len %d: want error, got nil", n)
		}
	}
}

func TestVLANDecodeDoesNotModifyInput(t *testing.T) {
	// dst, src, TPID 0x8100, TCI 0x0064 (VLAN 100), inner EtherType IPv4, then payload.
	frame := []byte{
		0xde, 0xad, 0x7a, 0x48, 0xcc, 0x37,
		0xd4, 0x04, 0xff, 0x01, 0x18, 0x1e,
		0x81, 0x00, 0x00, 0x64, 0x08, 0x00,
		0x45, 0x00, 0x00, 0x1c, 0x00, 0x00, 0x00, 0x00, 0x40, 0x11, 0x00, 0x00,
		0x0a, 0x00, 0x00, 0x01, 0x0a, 0x00, 0x00, 0x02,
		0x00, 0x35, 0x00, 0x35, 0x00, 0x08, 0x00, 0x00, // UDP 53 -> 53
	}
	orig := append([]byte(nil), frame...)

	p := NewPacket()
	if _, err := p.Decoder(frame, headerProtocolEthernet); err != nil {
		t.Fatal("unexpected error", err)
	}
	if !bytes.Equal(frame, orig) {
		t.Error("input buffer was modified by decoding")
	}
	if p.L2.Vlan != 100 {
		t.Errorf("Vlan = %d, want 100", p.L2.Vlan)
	}
	if p.L2.DstMAC != "de:ad:7a:48:cc:37" || p.L2.SrcMAC != "d4:04:ff:01:18:1e" {
		t.Errorf("MACs = %s/%s after tag removal", p.L2.DstMAC, p.L2.SrcMAC)
	}
	if _, ok := p.L3.(IPv4Header); !ok {
		t.Errorf("L3 = %T, want IPv4Header", p.L3)
	}
}
