package main

import (
	"flag"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/EdgeCast/vflow/stress/hammer"
)

// withOpts runs fn with a copy of the global options and restores them afterwards.
func withOpts(t *testing.T, fn func()) {
	t.Helper()
	saved := opts
	defer func() { opts = saved }()
	fn()
}

func TestFlagsAreRegistered(t *testing.T) {
	for _, name := range []string{
		"ipfix-port", "sflow-port", "ipfix-interval",
		"ipfix-rate-limit", "sflow-rate-limit", "vflow-addr",
	} {
		if flag.Lookup(name) == nil {
			t.Errorf("flag %q is not registered", name)
		}
	}
}

func TestFlagSetUpdatesOptions(t *testing.T) {
	withOpts(t, func() {
		if err := flag.Set("ipfix-port", "2055"); err != nil {
			t.Fatal(err)
		}
		if err := flag.Set("vflow-addr", "192.0.2.10"); err != nil {
			t.Fatal(err)
		}
		if opts.ipfixPort != 2055 {
			t.Errorf("ipfixPort = %d, want 2055", opts.ipfixPort)
		}
		if opts.vflowAddr != "192.0.2.10" {
			t.Errorf("vflowAddr = %q, want 192.0.2.10", opts.vflowAddr)
		}
	})
}

func TestDefaultOptions(t *testing.T) {
	if opts.ipfixPort != 4739 || opts.sflowPort != 6343 {
		t.Errorf("default ports = %d/%d, want 4739/6343", opts.ipfixPort, opts.sflowPort)
	}
	if opts.ipfixTick != "10s" {
		t.Errorf("default ipfix interval = %q, want 10s", opts.ipfixTick)
	}
	if opts.ipfixRateLimit != 25000 || opts.sflowRateLimit != 25000 {
		t.Errorf("default rate limits = %d/%d, want 25000/25000", opts.ipfixRateLimit, opts.sflowRateLimit)
	}
}

func TestConfigureAppliesOptions(t *testing.T) {
	withOpts(t, func() {
		opts.ipfixPort = 2055
		opts.sflowPort = 6344
		opts.ipfixTick = "3s"
		opts.ipfixRateLimit = 111
		opts.sflowRateLimit = 222

		ipfix := &hammer.IPFIX{}
		sflow := &hammer.SFlow{}
		if err := configure(ipfix, sflow); err != nil {
			t.Fatal("configure:", err)
		}
		if ipfix.Port != 2055 || ipfix.Tick.Seconds() != 3 || ipfix.RateLimit != 111 {
			t.Errorf("ipfix = port %d tick %v rate %d", ipfix.Port, ipfix.Tick, ipfix.RateLimit)
		}
		if sflow.Port != 6344 || sflow.RateLimit != 222 {
			t.Errorf("sflow = port %d rate %d", sflow.Port, sflow.RateLimit)
		}
	})
}

func TestConfigureRejectsBadInterval(t *testing.T) {
	withOpts(t, func() {
		opts.ipfixTick = "soon"
		if err := configure(&hammer.IPFIX{}, &hammer.SFlow{}); err == nil {
			t.Error("expected error for an unparseable interval")
		}
	})
}

type countingAttacker struct {
	runs *int32
}

func (c countingAttacker) Run() {
	atomic.AddInt32(c.runs, 1)
}

func TestRunAllRunsEveryAttacker(t *testing.T) {
	var runs int32
	runAll(countingAttacker{&runs}, countingAttacker{&runs}, countingAttacker{&runs})
	if got := atomic.LoadInt32(&runs); got != 3 {
		t.Errorf("ran %d attackers, want 3", got)
	}
}

func TestRunAllWaitsForAttackers(t *testing.T) {
	var (
		mu   sync.Mutex
		done bool
	)
	slow := attackerFunc(func() {
		mu.Lock()
		done = true
		mu.Unlock()
	})
	runAll(slow)
	mu.Lock()
	defer mu.Unlock()
	if !done {
		t.Error("runAll returned before the attacker finished")
	}
}

func TestRunAllWithNoAttackers(t *testing.T) {
	runAll()
}

type attackerFunc func()

func (f attackerFunc) Run() { f() }

// Compile-time check that the generators satisfy the attacker interface.
var (
	_ attacker = (*hammer.IPFIX)(nil)
	_ attacker = (*hammer.SFlow)(nil)
)

func TestRunWiresGeneratorsAndAttacks(t *testing.T) {
	withOpts(t, func() {
		opts.ipfixPort = 2055
		opts.sflowPort = 6344
		savedNew, savedSFlow, savedAttack := newIPFIX, newSFlow, attack
		defer func() { newIPFIX, newSFlow, attack = savedNew, savedSFlow, savedAttack }()

		var ipfix *hammer.IPFIX
		var sflow *hammer.SFlow
		newIPFIX = func(ip net.IP) (*hammer.IPFIX, error) {
			if !ip.Equal(net.ParseIP("192.0.2.10")) {
				t.Errorf("IPFIX constructed for %v, want 192.0.2.10", ip)
			}
			ipfix = &hammer.IPFIX{}
			return ipfix, nil
		}
		newSFlow = func(ip net.IP) (*hammer.SFlow, error) {
			sflow = &hammer.SFlow{}
			return sflow, nil
		}
		var attacked []attacker
		attack = func(a ...attacker) { attacked = a }

		if err := run("192.0.2.10"); err != nil {
			t.Fatal("run:", err)
		}
		if ipfix.Port != 2055 || sflow.Port != 6344 {
			t.Errorf("ports = %d/%d, want 2055/6344", ipfix.Port, sflow.Port)
		}
		if len(attacked) != 2 || attacked[0] != ipfix || attacked[1] != sflow {
			t.Errorf("attack received %v, want the IPFIX and sFlow generators", attacked)
		}
	})
}

func TestRunPropagatesConstructorErrors(t *testing.T) {
	savedNew, savedSFlow, savedAttack := newIPFIX, newSFlow, attack
	defer func() { newIPFIX, newSFlow, attack = savedNew, savedSFlow, savedAttack }()

	attack = func(...attacker) { t.Error("attack must not start after a constructor failure") }
	boom := errString("no raw socket")

	newIPFIX = func(net.IP) (*hammer.IPFIX, error) { return nil, boom }
	if err := run("192.0.2.10"); err != boom {
		t.Errorf("IPFIX failure: err = %v, want %v", err, boom)
	}

	newIPFIX = func(net.IP) (*hammer.IPFIX, error) { return &hammer.IPFIX{}, nil }
	newSFlow = func(net.IP) (*hammer.SFlow, error) { return nil, boom }
	if err := run("192.0.2.10"); err != boom {
		t.Errorf("sFlow failure: err = %v, want %v", err, boom)
	}
}

func TestRunRejectsBadIntervalBeforeAttacking(t *testing.T) {
	withOpts(t, func() {
		opts.ipfixTick = "never"
		savedNew, savedSFlow, savedAttack := newIPFIX, newSFlow, attack
		defer func() { newIPFIX, newSFlow, attack = savedNew, savedSFlow, savedAttack }()

		newIPFIX = func(net.IP) (*hammer.IPFIX, error) { return &hammer.IPFIX{}, nil }
		newSFlow = func(net.IP) (*hammer.SFlow, error) { return &hammer.SFlow{}, nil }
		attack = func(...attacker) { t.Error("attack must not start with a bad interval") }

		if err := run("192.0.2.10"); err == nil {
			t.Error("expected error for a bad interval")
		}
	})
}

type errString string

func (e errString) Error() string { return string(e) }

func TestVflowAddrParses(t *testing.T) {
	if net.ParseIP(opts.vflowAddr) == nil {
		t.Errorf("default vflow address %q does not parse", opts.vflowAddr)
	}
}
