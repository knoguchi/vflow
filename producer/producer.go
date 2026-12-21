//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    producer.go
//: details: vflow kafka producer engine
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

package producer

import (
	"errors"
	"log"
	"sync"
)

// Producer forwards decoded messages from Chan to one message queue.
type Producer struct {
	MQ           MQueue
	MQConfigFile string
	MQErrorCount *uint64

	Topic string
	Chan  chan []byte

	Logger *log.Logger
}

// errUnknownMQ is returned by Run when the mqueue name was not recognized.
var errUnknownMQ = errors.New("unknown message queue name")

// MQueue is a message queue backend. Its methods are unexported, so only this
// package implements it.
type MQueue interface {
	setup(string, *log.Logger) error
	inputMsg(string, chan []byte, *uint64)
}

// NewProducer returns a Producer for the queue named mqName: kafka,
// kafka.sarama, kafka.segmentio, nsq, nats, or rawSocket. For an unknown name,
// MQ is nil and Run returns an error.
func NewProducer(mqName string) *Producer {
	var mqRegistered = map[string]MQueue{
		"kafka":           new(KafkaSarama),
		"kafka.sarama":    new(KafkaSarama),
		"kafka.segmentio": new(KafkaSegmentio),
		"nsq":             new(NSQ),
		"nats":            new(NATS),
		"rawSocket":       new(RawSocket),
	}

	return &Producer{
		MQ: mqRegistered[mqName],
	}
}

// Run sets up the queue and forwards messages from Chan until Shutdown closes
// Chan. It returns an error if the queue name is unknown or setup fails.
func (p *Producer) Run() error {
	var (
		wg  sync.WaitGroup
		err error
	)

	// NewProducer leaves MQ nil for an unrecognized mqueue name.
	if p.MQ == nil {
		return errUnknownMQ
	}

	err = p.MQ.setup(p.MQConfigFile, p.Logger)
	if err != nil {
		return err
	}

	wg.Go(func() {
		topic := p.Topic
		p.MQ.inputMsg(topic, p.Chan, p.MQErrorCount)
	})

	wg.Wait()

	return nil
}

// Shutdown closes Chan, which stops Run once the queue has drained.
func (p *Producer) Shutdown() {
	close(p.Chan)
}
