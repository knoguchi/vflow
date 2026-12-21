//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    tsdb.go
//: details: TSDB insget handler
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

package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// TSDB writes metrics to a time series database over HTTP.
type TSDB struct {
	API   string
	VHost string
}

// TSDBDataPoint is one metric sample in a TSDB put request.
type TSDBDataPoint struct {
	Metric    string `json:"metric"`
	Timestamp int64  `json:"timestamp"`
	Value     int64  `json:"value"`
	Tags      struct {
		Host string `json:"host"`
		Type string `json:"type"`
	}
}

// TSDBResp is the TSDB response to a put request.
type TSDBResp struct {
	Failed  int `json:"failed"`
	Success int `json:"success"`
}

// Netflow writes flow metrics for hostname to TSDB.
func (t TSDB) Netflow(hostname string) error {
	var (
		dps    []TSDBDataPoint
		values []int64
	)

	flow, lastFlow, err := getFlow(t.VHost, hostname)
	if err != nil {
		return err
	}

	delta := flow.Timestamp - lastFlow.Timestamp
	if err := checkInterval(delta); err != nil {
		return err
	}

	metrics := [][]string{
		{"ipfix", "udp.rate"},
		{"sflow", "udp.rate"},
		{"ipfix", "decode.rate"},
		{"sflow", "decode.rate"},
		{"ipfix", "mq.error.rate"},
		{"sflow", "mq.error.rate"},
		{"ipfix", "workers"},
		{"sflow", "workers"},
	}

	values = append(values, abs((flow.IPFIX.UDPCount-lastFlow.IPFIX.UDPCount)/delta))
	values = append(values, abs((flow.SFlow.UDPCount-lastFlow.SFlow.UDPCount)/delta))
	values = append(values, abs((flow.IPFIX.DecodedCount-lastFlow.IPFIX.DecodedCount)/delta))
	values = append(values, abs((flow.SFlow.DecodedCount-lastFlow.SFlow.DecodedCount)/delta))
	values = append(values, abs((flow.IPFIX.MQErrorCount-lastFlow.IPFIX.MQErrorCount)/delta))
	values = append(values, abs((flow.SFlow.MQErrorCount-lastFlow.SFlow.MQErrorCount)/delta))
	values = append(values, flow.IPFIX.Workers)
	values = append(values, flow.SFlow.Workers)

	for i, m := range metrics {
		dps = append(dps, TSDBDataPoint{
			Metric:    m[1],
			Timestamp: time.Now().Unix(),
			Value:     values[i],
			Tags: struct {
				Host string `json:"host"`
				Type string `json:"type"`
			}{
				Host: hostname,
				Type: m[0],
			},
		})

	}

	err = t.put(dps)

	return err
}

// System writes system metrics for hostname to TSDB.
func (t TSDB) System(hostname string) error {
	var dps []TSDBDataPoint

	sys := new(Sys)
	client := NewHTTP()
	err := client.Get(t.VHost+"/sys", sys)
	if err != nil {
		return err
	}

	metrics := []string{
		"mem.heap.alloc",
		"mem.alloc",
		"mcache.inuse",
		"mem.total.alloc",
		"mem.heap.sys",
		"num.goroutine",
	}

	values := []int64{
		sys.MemHeapAlloc,
		sys.MemAlloc,
		sys.MCacheInuse,
		sys.MemTotalAlloc,
		sys.MemHeapSys,
		sys.NumGoroutine,
	}

	for i, m := range metrics {
		dps = append(dps, TSDBDataPoint{
			Metric:    m,
			Timestamp: time.Now().Unix(),
			Value:     values[i],
			Tags: struct {
				Host string `json:"host"`
				Type string `json:"type"`
			}{
				Host: hostname,
			},
		})

	}

	err = t.put(dps)

	return err
}

func (t TSDB) put(dps []TSDBDataPoint) error {
	b, err := json.Marshal(dps)
	if err != nil {
		return err
	}

	api := fmt.Sprintf("%s/api/put", t.API)
	client := NewHTTP()
	status, b, err := client.Post(api, "application/json", string(b))
	if err != nil {
		return err
	}

	// OpenTSDB answers a plain write with an empty body; only a non-empty body carries details.
	resp := TSDBResp{}
	if len(bytes.TrimSpace(b)) > 0 {
		if err := json.Unmarshal(b, &resp); err != nil {
			if !isSuccess(status) {
				return fmt.Errorf("TSDB HTTP %d: %s", status, string(b))
			}
			return fmt.Errorf("TSDB response: %w", err)
		}
	}

	if resp.Failed > 0 {
		return errors.New("TSDB error")
	}

	if !isSuccess(status) {
		return fmt.Errorf("TSDB HTTP %d: %s", status, string(b))
	}

	return nil
}
