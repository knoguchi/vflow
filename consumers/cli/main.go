//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    main.go
//: details: TODO
//: author:  Mehrdad Arshad Rad
//: date:    05/25/2017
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

// Package main is the command line vflow IPFIX consumer with simple filter feature
package main

import (
	"encoding/json"
	"flag"
	"log"
	"sync"
	"time"

	"github.com/Shopify/sarama"
	cluster "github.com/bsm/sarama-cluster"
)

type options struct {
	Broker  string
	Topic   string
	Id      int
	Value   string
	Debug   bool
	Workers int
}

type dataField struct {
	I int
	V interface{}
}

type ipfix struct {
	AgentID  string
	DataSets [][]dataField
}

// msgSource is the part of a cluster consumer the worker loop needs
type msgSource interface {
	Messages() <-chan *sarama.ConsumerMessage
	MarkOffset(msg *sarama.ConsumerMessage, metadata string)
}

// consumerSource is a msgSource that can be closed
type consumerSource interface {
	msgSource
	Close() error
}

var opts options

func init() {
	flag.StringVar(&opts.Broker, "broker", "127.0.0.1:9092", "broker ipaddress:port")
	flag.StringVar(&opts.Topic, "topic", "vflow.ipfix", "kafka topic")
	flag.StringVar(&opts.Value, "value", "8.8.8.8", "element value - string")
	flag.BoolVar(&opts.Debug, "debug", false, "enabled/disabled debug")
	flag.IntVar(&opts.Id, "id", 12, "IPFIX element ID")
	flag.IntVar(&opts.Workers, "workers", 16, "workers number / partition number")
}

func main() {
	flag.Parse()

	config := cluster.NewConfig()
	config.Consumer.Return.Errors = true
	config.Group.Return.Notifications = true

	runWorkers(opts.Workers, func() (consumerSource, error) {
		return cluster.NewConsumer([]string{opts.Broker}, "mygroup", []string{opts.Topic}, config)
	}, 10*time.Second, opts.Debug, opts.Id, opts.Value)
}

// runWorkers starts one consumer per worker and blocks until all of them stop.
func runWorkers(workers int, open func() (consumerSource, error), every time.Duration, debug bool, id int, value string) {
	var wg sync.WaitGroup

	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func(ti int) {
			defer wg.Done()

			consumer, err := open()
			if err != nil {
				panic(err)
			}
			defer consumer.Close()

			consume(ti, consumer, time.Tick(every), debug, id, value)
		}(i)
	}

	wg.Wait()
}

// consume reads messages until the source's channel is closed, logging the
// data sets whose element id carries the wanted value and marking each offset.
func consume(ti int, src msgSource, tick <-chan time.Time, debug bool, id int, value string) {
	pCount := 0
	count := 0

	for {
		select {
		case <-tick:
			if debug {
				log.Printf("partition GroupId#%d,  rate=%d\n", ti, (count-pCount)/10)
			}
			pCount = count
		case msg, more := <-src.Messages():
			if !more {
				return
			}
			for _, data := range matchDataSets(msg.Value, id, value) {
				log.Printf("%#v\n", data)
			}

			src.MarkOffset(msg, "")
			count++
		}
	}
}

// matchDataSets decodes one IPFIX JSON record and returns a copy of each data
// set for every field that has element id with the wanted value.
// Decode errors are logged and yield nil.
func matchDataSets(raw []byte, id int, value string) [][]dataField {
	var objmap ipfix
	if err := json.Unmarshal(raw, &objmap); err != nil {
		log.Println(err)
		return nil
	}

	var out [][]dataField
	for _, data := range objmap.DataSets {
		for _, dd := range data {
			if dd.I == id && dd.V == value {
				out = append(out, data)
			}
		}
	}
	return out
}
