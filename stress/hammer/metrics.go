package hammer

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are registered once per process: prometheus panics on duplicate
// registration, and the generators are constructed more than once in tests.

type MetricsIPFIX struct {
	sendOK          prometheus.Counter
	sendErr         prometheus.Counter
	sendTemplate    prometheus.Counter
	sendTemplateOpt prometheus.Counter
	sendData        prometheus.Counter
}

var (
	ipfixMetricsOnce sync.Once
	ipfixMetrics     *MetricsIPFIX
	sflowMetricsOnce sync.Once
	sflowMetrics     *MetricsSFlow
)

// NewMetricsIPFIX registers the IPFIX stress metrics once and returns them.
func NewMetricsIPFIX() *MetricsIPFIX {
	ipfixMetricsOnce.Do(func() { ipfixMetrics = newMetricsIPFIX() })
	return ipfixMetrics
}

func newMetricsIPFIX() *MetricsIPFIX {
	m := MetricsIPFIX{
		sendOK: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ipfix_send_ok"}),
		sendErr: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ipfix_send_err"}),
		sendTemplate: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ipfix_send_template"}),
		sendTemplateOpt: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ipfix_send_template_opt"}),
		sendData: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ipfix_send_data"}),
	}
	prometheus.MustRegister(m.sendOK, m.sendErr, m.sendTemplate, m.sendTemplateOpt, m.sendData)
	return &m
}

type MetricsSFlow struct {
	sendOK   prometheus.Counter
	sendErr  prometheus.Counter
	sendData prometheus.Counter
}

// NewMetricsSFlow registers the sFlow stress metrics once and returns them.
func NewMetricsSFlow() *MetricsSFlow {
	sflowMetricsOnce.Do(func() { sflowMetrics = newMetricsSFlow() })
	return sflowMetrics
}

func newMetricsSFlow() *MetricsSFlow {
	m := MetricsSFlow{
		sendOK: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sflow_send_ok"}),
		sendErr: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sflow_send_err"}),
		sendData: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sflow_send_data"}),
	}
	prometheus.MustRegister(m.sendOK, m.sendErr, m.sendData)
	return &m
}
