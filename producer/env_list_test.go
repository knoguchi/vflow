package producer

import (
	"reflect"
	"testing"
)

// A semicolon-separated env value must yield every entry, not only the last.
func TestSaramaLoadEnvBrokerList(t *testing.T) {
	t.Setenv("VFLOW_KAFKA_BROKERS", "a:9092;b:9092;c:9092")
	k := &KafkaSarama{config: KafkaSaramaConfig{Brokers: []string{"x:1"}}, logger: testLogger()}
	k.loadEnv("VFLOW_KAFKA")
	want := []string{"a:9092", "b:9092", "c:9092"}
	if !reflect.DeepEqual(k.config.Brokers, want) {
		t.Errorf("Brokers = %v, want %v", k.config.Brokers, want)
	}
}

func TestSegmentioLoadEnvBrokerList(t *testing.T) {
	t.Setenv("VFLOW_KAFKA_BROKERS", "a:9092;;b:9092;")
	k := &KafkaSegmentio{config: KafkaSegmentioConfig{Brokers: []string{"x:1"}}, logger: testLogger()}
	k.loadEnv("VFLOW_KAFKA")
	want := []string{"a:9092", "b:9092"}
	if !reflect.DeepEqual(k.config.Brokers, want) {
		t.Errorf("Brokers = %v, want %v (empty entries dropped)", k.config.Brokers, want)
	}
}

// A missing config file is optional: setup must not fail for it.
func TestSegmentioSetupMissingConfigIsOptional(t *testing.T) {
	k := new(KafkaSegmentio)
	if err := k.setup("/nonexistent/vflow-mq.conf", testLogger()); err != nil {
		t.Errorf("setup with missing config: %v, want nil", err)
	}
}
