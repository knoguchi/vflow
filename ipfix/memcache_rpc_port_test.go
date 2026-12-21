package ipfix

import "testing"

func TestRPCAddrUsesConfiguredPort(t *testing.T) {
	if got := rpcAddr("10.0.0.5", &RPCConfig{}); got != "10.0.0.5:8085" {
		t.Errorf("default port: rpcAddr = %s, want 10.0.0.5:8085", got)
	}
	if got := rpcAddr("10.0.0.5", &RPCConfig{Port: 9100}); got != "10.0.0.5:9100" {
		t.Errorf("configured port: rpcAddr = %s, want 10.0.0.5:9100", got)
	}
}
