package main

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// withFastDyn shortens the dynamic worker timers for one test.
func withFastDyn(t *testing.T) {
	oldTick, oldSample := dynTickInterval, dynSampleInterval
	dynTickInterval, dynSampleInterval = time.Millisecond, 100*time.Microsecond
	t.Cleanup(func() { dynTickInterval, dynSampleInterval = oldTick, oldSample })
}

// runDyn runs loop in the background. At cleanup it stops the loop, waits
// for every worker it spawned to register, and closes them, so no worker is
// left consuming the shared channels for later tests.
func runDyn(t *testing.T, loop func(), stop *atomic.Bool, pool chan chan struct{}, workers *int32, pending func() int) {
	done := make(chan struct{})
	go func() {
		loop()
		close(done)
	}()
	t.Cleanup(func() {
		stop.Store(true)
		<-done

		// the test sets Workers to 1 for itself; the rest are in pool
		waitFor(t, "spawned workers to register", func() bool {
			return len(pool) == int(atomic.LoadInt32(workers))-1
		})
		waitFor(t, "backlog to drain", func() bool { return pending() == 0 })
		for len(pool) > 0 {
			close(<-pool)
		}
	})
}

// backlog returns n copies of a buffer with room for a full UDP payload,
// so the worker's buffer pool accepts it back.
func backlog(payload []byte, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		b := make([]byte, 1500)
		copy(b, payload)
		out[i] = b[:len(payload)]
	}
	return out
}

// The dynamic loop reads the channel backlog over 30 samples. With no
// consumers, 20 queued datagrams give a load of 600, which spawns 100 workers.
// Once the backlog drains, the loop shrinks the pool again. The backlog is
// junk so the workers drop it without publishing anything.

func TestSFlowDynWorkersScaleUpAndDown(t *testing.T) {
	withFastDyn(t)

	s := &SFlow{workers: 1, pool: make(chan chan struct{}, maxWorkers)}
	atomic.StoreInt32(&s.stats.Workers, 1)

	for _, body := range backlog([]byte("junk"), 20) {
		sFlowUDPCh <- SFUDPMsg{raddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, body: body}
	}

	runDyn(t, s.dynWorkers, &s.stop, s.pool, &s.stats.Workers, func() int { return len(sFlowUDPCh) })
	waitFor(t, "sflow scale up", func() bool { return atomic.LoadInt32(&s.stats.Workers) == 101 })
	waitFor(t, "sflow scale down", func() bool { return atomic.LoadInt32(&s.stats.Workers) < 101 })
}

func TestIPFIXDynWorkersScaleUpAndDown(t *testing.T) {
	withFastDyn(t)

	i := &IPFIX{workers: 1, pool: make(chan chan struct{}, maxWorkers)}
	atomic.StoreInt32(&i.stats.Workers, 1)

	for _, body := range backlog([]byte("junk"), 20) {
		ipfixUDPCh <- IPFIXUDPMsg{raddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, body: body}
	}

	runDyn(t, i.dynWorkers, &i.stop, i.pool, &i.stats.Workers, func() int { return len(ipfixUDPCh) })
	waitFor(t, "ipfix scale up", func() bool { return atomic.LoadInt32(&i.stats.Workers) == 101 })
	waitFor(t, "ipfix scale down", func() bool { return atomic.LoadInt32(&i.stats.Workers) < 101 })
}

func TestNetflowV5DynWorkersScaleUpAndDown(t *testing.T) {
	withFastDyn(t)

	n := &NetflowV5{workers: 1, pool: make(chan chan struct{}, maxWorkers)}
	atomic.StoreInt32(&n.stats.Workers, 1)

	for _, body := range backlog([]byte("junk"), 20) {
		netflowV5UDPCh <- NetflowV5UDPMsg{raddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, body: body}
	}

	runDyn(t, n.dynWorkers, &n.stop, n.pool, &n.stats.Workers, func() int { return len(netflowV5UDPCh) })
	waitFor(t, "netflow v5 scale up", func() bool { return atomic.LoadInt32(&n.stats.Workers) == 101 })
	waitFor(t, "netflow v5 scale down", func() bool { return atomic.LoadInt32(&n.stats.Workers) < 101 })
}

func TestNetflowV9DynWorkersScaleUpAndDown(t *testing.T) {
	withFastDyn(t)

	n := &NetflowV9{workers: 1, pool: make(chan chan struct{}, maxWorkers)}
	atomic.StoreInt32(&n.stats.Workers, 1)

	for _, body := range backlog([]byte("junk"), 20) {
		netflowV9UDPCh <- NetflowV9UDPMsg{raddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, body: body}
	}

	runDyn(t, n.dynWorkers, &n.stop, n.pool, &n.stats.Workers, func() int { return len(netflowV9UDPCh) })
	waitFor(t, "netflow v9 scale up", func() bool { return atomic.LoadInt32(&n.stats.Workers) == 101 })
	waitFor(t, "netflow v9 scale down", func() bool { return atomic.LoadInt32(&n.stats.Workers) < 101 })
}
