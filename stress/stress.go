//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    stress.go
//: author:  Mehrdad Arshad Rad
//: date:    02/01/2017
//:
//: Licensed under the Apache License, Version 2.0 (the "License");
//: you may not use this file except in compliance with the License.
//: You may obtain a copy of the License at
//:
//:     http://www.apache.org/licenses/LICENSE-2.0
//:
//: Unless required by applicable law or agreed to in writing, software
//: distributed under the License is distributed on an "AS IS" BASIS,
//: WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//: See the License for the specific language governing permissions and
//: limitations under the License.
//: ----------------------------------------------------------------------------

// Command stress generates IPFIX and sFlow test traffic against a collector.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/knoguchi/vflow/stress/hammer"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var opts = struct {
	vflowAddr      string
	ipfixPort      int
	sflowPort      int
	prometheusPort int
	ipfixTick      string
	ipfixRateLimit int
	sflowRateLimit int
}{
	"127.0.0.1",
	4739,
	6343,
	8090,
	"10s",
	25000,
	25000,
}

func init() {
	flag.IntVar(&opts.ipfixPort, "ipfix-port", opts.ipfixPort, "ipfix port number")
	flag.IntVar(&opts.sflowPort, "sflow-port", opts.sflowPort, "sflow port number")
	flag.IntVar(&opts.prometheusPort, "prometheus-port", opts.prometheusPort, "prometheus metrics port number")
	flag.StringVar(&opts.ipfixTick, "ipfix-interval", opts.ipfixTick, "ipfix template interval in seconds")
	flag.IntVar(&opts.ipfixRateLimit, "ipfix-rate-limit", opts.ipfixRateLimit, "ipfix rate limit packets per second")
	flag.IntVar(&opts.sflowRateLimit, "sflow-rate-limit", opts.sflowRateLimit, "sflow rate limit packets per second")
	flag.StringVar(&opts.vflowAddr, "vflow-addr", opts.vflowAddr, "vflow ip address")
}

// attacker is a traffic generator that runs until it fails.
type attacker interface {
	Run()
}

// Generator constructors and the attack loop are variables so tests can
// replace them; the real ones open raw sockets and never return.
var (
	newIPFIX = hammer.NewIPFIX
	newSFlow = hammer.NewSFlow
	attack   = runAll
)

func main() {
	flag.Parse()

	http.Handle("/metrics", promhttp.Handler())
	go func() {
		log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", opts.prometheusPort), nil))
	}()

	if err := run(opts.vflowAddr); err != nil {
		log.Fatal(err)
	}
}

// run builds and configures both generators for the target address and
// starts them.
func run(addr string) error {
	vflow := net.ParseIP(addr)

	ipfix, err := newIPFIX(vflow)
	if err != nil {
		return err
	}
	sflow, err := newSFlow(vflow)
	if err != nil {
		return err
	}
	if err := configure(ipfix, sflow); err != nil {
		return err
	}

	log.Printf("Stress is attacking %s target ...", addr)

	attack(ipfix, sflow)
	return nil
}

// configure applies the command line options to the generators.
func configure(ipfix *hammer.IPFIX, sflow *hammer.SFlow) error {
	tick, err := time.ParseDuration(opts.ipfixTick)
	if err != nil {
		return err
	}

	ipfix.Port = opts.ipfixPort
	ipfix.Tick = tick
	ipfix.RateLimit = opts.ipfixRateLimit

	sflow.Port = opts.sflowPort
	sflow.RateLimit = opts.sflowRateLimit

	return nil
}

// runAll runs every attacker concurrently and waits for all of them.
func runAll(attackers ...attacker) {
	var wg sync.WaitGroup
	for _, a := range attackers {
		wg.Add(1)
		go func(a attacker) {
			defer wg.Done()
			a.Run()
		}(a)
	}
	wg.Wait()
}
