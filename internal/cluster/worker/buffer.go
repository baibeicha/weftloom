package worker

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/baibeicha/weftloom/internal/cluster/aggregator"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

// MetricBuffer is an EventSink that accumulates events locally and exports them in discrete EventBatches.
type MetricBuffer struct {
	mu sync.Mutex

	jobID    string
	workerID string
	epoch    int64
	sequence int64

	windowStart time.Time

	// Window counters
	streamsOpened  int64
	streamsClosed  int64
	messagesSent   int64
	messagesRcvd   int64
	requestsFailed int64

	// Window errors
	errors       map[string]int64
	errorClasses map[string]int64

	// Window histograms
	messageHist     *hdrhistogram.Histogram
	rawMessageHist  *hdrhistogram.Histogram
	scheduleLagHist *hdrhistogram.Histogram
}

// NewMetricBuffer creates an empty metric buffer for a worker and job.
func NewMetricBuffer(jobID, workerID string, epoch int64) *MetricBuffer {
	return &MetricBuffer{
		jobID:           jobID,
		workerID:        workerID,
		epoch:           epoch,
		windowStart:     time.Now(),
		errors:          make(map[string]int64),
		errorClasses:    make(map[string]int64),
		messageHist:     hdrhistogram.New(1, 60000000, 3),
		rawMessageHist:  hdrhistogram.New(1, 60000000, 3),
		scheduleLagHist: hdrhistogram.New(1, 60000000, 3),
	}
}

var _ metrics.EventSink = (*MetricBuffer)(nil)

func (m *MetricBuffer) RecordStreamOpened(latency time.Duration) {
	atomic.AddInt64(&m.streamsOpened, 1)
}

func (m *MetricBuffer) RecordStreamClosed(duration time.Duration) {
	atomic.AddInt64(&m.streamsClosed, 1)
}

func (m *MetricBuffer) RecordMessageSent() {
	atomic.AddInt64(&m.messagesSent, 1)
}

func (m *MetricBuffer) RecordMessageReceived() {
	atomic.AddInt64(&m.messagesRcvd, 1)
}

func (m *MetricBuffer) RecordMessageLatency(correctedLatency time.Duration) {
	micros := boundMicros(correctedLatency)
	m.mu.Lock()
	_ = m.messageHist.RecordValue(micros)
	m.mu.Unlock()
}

func (m *MetricBuffer) RecordRawLatency(rawLatency time.Duration) {
	micros := boundMicros(rawLatency)
	m.mu.Lock()
	_ = m.rawMessageHist.RecordValue(micros)
	m.mu.Unlock()
}

func (m *MetricBuffer) RecordScheduleLag(lag time.Duration) {
	micros := boundMicros(lag)
	m.mu.Lock()
	_ = m.scheduleLagHist.RecordValue(micros)
	m.mu.Unlock()
}

func (m *MetricBuffer) RecordError(err error) {
	if err == nil {
		return
	}
	atomic.AddInt64(&m.requestsFailed, 1)

	m.mu.Lock()
	defer m.mu.Unlock()
	msg := err.Error()
	m.errors[msg]++
	m.errorClasses["ERROR"]++
}

// Flush extracts accumulated metrics into a new pb.EventBatch and resets window state.
func (m *MetricBuffer) Flush() *pb.EventBatch {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	m.sequence++

	batch := &pb.EventBatch{
		JobId:               m.jobID,
		WorkerId:            m.workerID,
		Epoch:               m.epoch,
		Sequence:            m.sequence,
		WindowStartUnixNano: m.windowStart.UnixNano(),
		WindowEndUnixNano:   now.UnixNano(),
		Counters: map[string]int64{
			"streams_opened":        atomic.SwapInt64(&m.streamsOpened, 0),
			"streams_closed":        atomic.SwapInt64(&m.streamsClosed, 0),
			"messages_sent":         atomic.SwapInt64(&m.messagesSent, 0),
			"messages_received":     atomic.SwapInt64(&m.messagesRcvd, 0),
			"requests_failed_total": atomic.SwapInt64(&m.requestsFailed, 0),
		},
		Errors:       m.errors,
		ErrorClasses: m.errorClasses,
		Histograms: map[string]*pb.HistogramData{
			"message":      aggregator.SerializeHistogram(m.messageHist),
			"raw_message":  aggregator.SerializeHistogram(m.rawMessageHist),
			"schedule_lag": aggregator.SerializeHistogram(m.scheduleLagHist),
		},
	}

	// Reset window
	m.windowStart = now
	m.errors = make(map[string]int64)
	m.errorClasses = make(map[string]int64)
	m.messageHist = hdrhistogram.New(1, 60000000, 3)
	m.rawMessageHist = hdrhistogram.New(1, 60000000, 3)
	m.scheduleLagHist = hdrhistogram.New(1, 60000000, 3)

	return batch
}

func boundMicros(d time.Duration) int64 {
	m := d.Microseconds()
	if m < 1 {
		m = 1
	}
	if m > 60000000 {
		m = 60000000
	}
	return m
}
