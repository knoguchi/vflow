//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    store.go
//: details: interface to other store back-end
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
	"io"
	"net/http"
	"os"
	"time"
)

// Monitor stores system and netflow statistics.
type Monitor interface {
	System(string) error
	Netflow(string) error
}

// IPFIX holds IPFIX collector metrics.
type IPFIX struct {
	UDPQueue       int64
	UDPMirrorQueue int64
	MessageQueue   int64
	UDPCount       int64
	DecodedCount   int64
	MQErrorCount   int64
	Workers        int64
}

// SFlow holds sFlow collector metrics.
type SFlow struct {
	UDPQueue     int64
	MessageQueue int64
	UDPCount     int64
	DecodedCount int64
	MQErrorCount int64
	Workers      int64
}

// NetflowV5 holds NetFlow v5 collector metrics.
type NetflowV5 struct {
	UDPQueue     int64
	MessageQueue int64
	UDPCount     int64
	DecodedCount int64
	MQErrorCount int64
	Workers      int64
}

// NetflowV9 holds NetFlow v9 collector metrics.
type NetflowV9 struct {
	UDPQueue     int64
	MessageQueue int64
	UDPCount     int64
	DecodedCount int64
	MQErrorCount int64
	Workers      int64
}

// Flow holds the metrics for IPFIX and sFlow combined.
type Flow struct {
	StartTime int64
	Timestamp int64
	IPFIX     IPFIX
	SFlow     SFlow
	NetflowV5 NetflowV5
	NetflowV9 NetflowV9
}

// Sys holds system and Go runtime statistics.
type Sys struct {
	MemHeapAlloc    int64
	MemAlloc        int64
	MCacheInuse     int64
	GCNext          int64
	MemTotalAlloc   int64
	GCSys           int64
	MemHeapSys      int64
	NumGoroutine    int64
	NumLogicalCPU   int64
	MemHeapReleased int64
}

// Client fetches collector statistics over HTTP.
type Client struct {
	client *http.Client
}

// NewHTTP returns a Client for HTTP requests.
func NewHTTP() *Client {
	return &Client{
		client: new(http.Client),
	}
}

// Get fetches url and decodes the JSON response into s.
func (c *Client) Get(url string, s any) error {

	resp, err := c.client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	err = json.Unmarshal(body, &s)
	if err != nil {
		return err
	}

	return nil
}

// Post sends query and returns the HTTP status and response body. Callers decide
// what a non-2xx status means, since each backend reports errors differently.
func (c *Client) Post(url string, cType, query string) (int, []byte, error) {
	resp, err := c.client.Post(url, cType, bytes.NewBufferString(query))
	if err != nil {
		return 0, nil, err
	}

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}

	return resp.StatusCode, body, nil
}

func isSuccess(status int) bool {
	return status >= 200 && status <= 299
}

func getFlow(vhost, host string) (*Flow, *Flow, error) {
	lastFlowFile := "/tmp/vflow.mon.lastflow." + host

	flow := new(Flow)
	lastFlow := new(Flow)

	client := NewHTTP()
	err := client.Get(vhost+"/flow", flow)
	if err != nil {
		return nil, nil, err
	}

	flow.Timestamp = time.Now().Unix()

	b, err := os.ReadFile(lastFlowFile)
	if err != nil {
		b, _ = json.Marshal(flow)
		os.WriteFile(lastFlowFile, b, 0644)
		return nil, nil, err
	}

	err = json.Unmarshal(b, &lastFlow)
	if err != nil {
		return nil, nil, err
	}

	b, err = json.Marshal(flow)
	if err != nil {
		return nil, nil, err
	}

	os.WriteFile(lastFlowFile, b, 0644)

	// once the vFlow restarted
	if flow.StartTime != lastFlow.StartTime {
		os.Exit(1)
	}

	return flow, lastFlow, err
}

// checkInterval rejects a non-positive interval between two samples, which
// happens when two runs fall in the same second and would divide by zero.
func checkInterval(delta int64) error {
	if delta <= 0 {
		return errors.New("no time elapsed since the last sample")
	}
	return nil
}
