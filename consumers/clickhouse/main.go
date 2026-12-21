//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    main.go
//: details: TODO
//: author:  Mehrdad Arshad Rad
//: date:    06/01/2017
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

// Package main is the vflow IPFIX consumer for the ClickHouse database (https://clickhouse.com)
package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"sync"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2" // registers the "clickhouse" database/sql driver
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/IBM/sarama"
	"github.com/knoguchi/vflow/consumers/group"
)

type options struct {
	Broker  string
	Topic   string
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

type dIPFIXSample struct {
	device string
	src    string
	dst    string
	srcASN uint64
	dstASN uint64
	proto  uint8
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
	flag.BoolVar(&opts.Debug, "debug", false, "enabled/disabled debug")
	flag.IntVar(&opts.Workers, "workers", 16, "workers number / partition number")
}

func main() {
	var ch = make(chan ipfix, 10000)

	flag.Parse()

	for i := 0; i < 5; i++ {
		go ingestClickHouse(ch)
	}

	runWorkers(opts.Workers, func() (consumerSource, error) {
		return group.Open([]string{opts.Broker}, "mygroup", []string{opts.Topic})
	}, 10*time.Second, opts.Debug, ch)
}

// runWorkers starts one consumer per worker and blocks until all of them stop.
func runWorkers(workers int, open func() (consumerSource, error), every time.Duration, debug bool, ch chan<- ipfix) {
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

			consume(ti, consumer, time.Tick(every), debug, ch)
		}(i)
	}

	wg.Wait()
}

// consume reads messages until the source's channel is closed, forwarding each
// decoded record to ch and marking its offset.
func consume(ti int, src msgSource, tick <-chan time.Time, debug bool, ch chan<- ipfix) {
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
			handleMessage(msg.Value, ch)

			src.MarkOffset(msg, "")
			count++
		}
	}
}

// handleMessage decodes one IPFIX JSON record and forwards it to ch.
// Decode errors are logged and the record is dropped.
func handleMessage(raw []byte, ch chan<- ipfix) {
	var objmap ipfix
	if err := json.Unmarshal(raw, &objmap); err != nil {
		log.Println(err)
		return
	}
	ch <- objmap
}

// decodeDataSet maps the IPFIX elements of one data set onto a sample row.
func decodeDataSet(data []dataField) dIPFIXSample {
	s := dIPFIXSample{}
	for _, dd := range data {
		switch dd.I {
		case 8, 27:
			s.src = dd.V.(string)
		case 12, 28:
			s.dst = dd.V.(string)
		case 16:
			s.srcASN = uint64(dd.V.(float64))
		case 17:
			s.dstASN = uint64(dd.V.(float64))
		case 4:
			s.proto = uint8(dd.V.(float64))
		}
	}
	return s
}

// batchSize is the number of records written per transaction
const batchSize = 10000

// sampleExecer is the part of *sql.Stmt used to write one row
type sampleExecer interface {
	Exec(args ...interface{}) (sql.Result, error)
}

// insertSamples takes n records from ch and writes one row per data set.
func insertSamples(stmt sampleExecer, ch <-chan ipfix, n int) error {
	var sample ipfix

	for i := 0; i < n; i++ {
		sample = <-ch
		for _, data := range sample.DataSets {
			s := decodeDataSet(data)
			if _, err := stmt.Exec(
				time.Now(),
				time.Now(),
				sample.AgentID,
				s.src,
				s.dst,
				s.srcASN,
				s.dstASN,
				s.proto,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func ingestClickHouse(ch chan ipfix) {
	connect, err := sql.Open("clickhouse", "clickhouse://127.0.0.1:9000?debug=false")
	if err != nil {
		log.Fatal(err)
	}
	if err := connect.Ping(); err != nil {
		var exception *proto.Exception
		if errors.As(err, &exception) {
			log.Printf("[%d] %s \n%s\n", exception.Code, exception.Message, exception.StackTrace)
		} else {
			log.Println(err)
		}
		return
	}

	for {
		tx, err := connect.Begin()
		if err != nil {
			log.Fatal(err)
		}
		stmt, err := tx.Prepare("INSERT INTO vflow.samples (date,time,device,src,dst,srcASN,dstASN, proto) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
		if err != nil {
			log.Fatal(err)
		}

		if err := insertSamples(stmt, ch, batchSize); err != nil {
			log.Fatal(err)
		}

		go func(tx *sql.Tx) {
			if err := tx.Commit(); err != nil {
				log.Fatal(err)
			}
		}(tx)
	}
}
