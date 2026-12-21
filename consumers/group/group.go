// Package group adapts a Kafka consumer group (IBM/sarama) to the message
// source the vflow consumers read from.
package group

import (
	"context"
	"log"
	"sync"

	"github.com/IBM/sarama"
)

// Source delivers messages from a Kafka consumer group. Read them from
// Messages, and call MarkOffset after each message is processed so the group
// commits its offset.
type Source struct {
	group  sarama.ConsumerGroup
	msgs   chan *sarama.ConsumerMessage
	cancel context.CancelFunc
	done   chan struct{}

	mu       sync.Mutex
	sessions map[*sarama.ConsumerMessage]sarama.ConsumerGroupSession
}

// Open joins the consumer group groupID on brokers and starts consuming topics.
// Call Close to leave the group.
func Open(brokers []string, groupID string, topics []string) (*Source, error) {
	cfg := sarama.NewConfig()
	cfg.Consumer.Return.Errors = true

	g, err := sarama.NewConsumerGroup(brokers, groupID, cfg)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Source{
		group:    g,
		msgs:     make(chan *sarama.ConsumerMessage),
		cancel:   cancel,
		done:     make(chan struct{}),
		sessions: make(map[*sarama.ConsumerMessage]sarama.ConsumerGroupSession),
	}

	go func() {
		for err := range g.Errors() {
			log.Println("consumer group:", err)
		}
	}()

	go s.run(ctx, topics)

	return s, nil
}

// run keeps the group session alive; Consume returns on every rebalance.
func (s *Source) run(ctx context.Context, topics []string) {
	defer close(s.done)
	defer close(s.msgs)

	for {
		if err := s.group.Consume(ctx, topics, handler{s}); err != nil {
			log.Println("consumer group:", err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}

// Messages returns the channel that delivers consumed messages. Close closes
// it.
func (s *Source) Messages() <-chan *sarama.ConsumerMessage { return s.msgs }

// MarkOffset marks msg as processed so the group can commit its offset. The
// metadata argument is not used.
func (s *Source) MarkOffset(msg *sarama.ConsumerMessage, metadata string) {
	s.mu.Lock()
	sess, ok := s.sessions[msg]
	delete(s.sessions, msg)
	s.mu.Unlock()

	if ok {
		sess.MarkMessage(msg, metadata)
	}
}

// Close leaves the consumer group and closes the Messages channel.
func (s *Source) Close() error {
	s.cancel()
	<-s.done
	return s.group.Close()
}

// handler implements sarama.ConsumerGroupHandler.
type handler struct{ s *Source }

// Setup implements sarama.ConsumerGroupHandler.
func (h handler) Setup(sarama.ConsumerGroupSession) error { return nil }

// Cleanup implements sarama.ConsumerGroupHandler.
func (h handler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim forwards claimed messages to the source until the session ends.
func (h handler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			h.s.mu.Lock()
			h.s.sessions[msg] = sess
			h.s.mu.Unlock()

			select {
			case h.s.msgs <- msg:
			case <-sess.Context().Done():
				h.s.mu.Lock()
				delete(h.s.sessions, msg)
				h.s.mu.Unlock()
				return nil
			}
		case <-sess.Context().Done():
			return nil
		}
	}
}
