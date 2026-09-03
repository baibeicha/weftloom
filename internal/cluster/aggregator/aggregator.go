package aggregator

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

type RPSSnapshot struct {
	Timestamp time.Time
	Sent      int64
}

// EndpointAggregator holds merged metrics for a single operation.
type EndpointAggregator struct {
	Operation        string
	MessagesSent     int64
	MessagesReceived int64
	Errors           int64
	MessageHist      *hdrhistogram.Histogram
	RawMessageHist   *hdrhistogram.Histogram
}

func newEndpointAggregator(op string) *EndpointAggregator {
	return &EndpointAggregator{
		Operation:      op,
		MessageHist:    hdrhistogram.New(1, 60000000, 3),
		RawMessageHist: hdrhistogram.New(1, 60000000, 3),
	}
}

// SerializeHistogram converts an HDR histogram into pb.HistogramData.
func SerializeHistogram(h *hdrhistogram.Histogram) *pb.HistogramData {
	if h == nil {
		return nil
	}
	snap := h.Export()
	bytes, _ := json.Marshal(snap)

	data := &pb.HistogramData{
		TotalCount:  h.TotalCount(),
		HdrSnapshot: bytes,
	}

	if h.TotalCount() > 0 {
		data.MinMicros = h.Min()
		data.MaxMicros = h.Max()
		data.MeanMicros = int64(h.Mean())
		data.P50Micros = h.ValueAtQuantile(50.0)
		data.P90Micros = h.ValueAtQuantile(90.0)
		data.P95Micros = h.ValueAtQuantile(95.0)
		data.P99Micros = h.ValueAtQuantile(99.0)
		data.P999Micros = h.ValueAtQuantile(99.9)
	}

	return data
}

// MergeHistogramData deserializes and merges a pb.HistogramData into dest.
func MergeHistogramData(dest *hdrhistogram.Histogram, data *pb.HistogramData) {
	if dest == nil || data == nil {
		return
	}
	if len(data.HdrSnapshot) > 0 {
		var snap hdrhistogram.Snapshot
		if err := json.Unmarshal(data.HdrSnapshot, &snap); err == nil {
			imported := hdrhistogram.Import(&snap)
			dest.Merge(imported)
			return
		}
	}

	// Fallback if snapshot is empty: record percentile bounds
	if data.TotalCount > 0 {
		_ = dest.RecordValues(data.MinMicros, 1)
		_ = dest.RecordValues(data.MaxMicros, 1)
		_ = dest.RecordValues(data.P50Micros, data.TotalCount/2)
	}
}

// Aggregator merges distributed metric event batches from workers into unified metrics.
type Aggregator struct {
	mu sync.RWMutex

	jobID          string
	epoch          int64
	lastSequences  map[string]int64
	lostBatches    int64
	dupBatches     int64
	deficitRPS     int64
	workerProgress map[string]*pb.WorkerJobStatus

	// Counters
	counters     map[string]int64
	errors       map[string]int64
	errorClasses map[string]int64

	// Histograms
	messageHist     *hdrhistogram.Histogram
	rawMessageHist  *hdrhistogram.Histogram
	scheduleLagHist *hdrhistogram.Histogram

	// Per-endpoint stats
	endpointStats map[string]*EndpointAggregator

	// Sliding-window for live rate calculation
	rpsSnapshots []RPSSnapshot
}

// NewAggregator creates a new metrics aggregator for a given job and epoch.
func NewAggregator(jobID string, epoch int64, deficitRPS int64) *Aggregator {
	return &Aggregator{
		jobID:           jobID,
		epoch:           epoch,
		lastSequences:   make(map[string]int64),
		counters:        make(map[string]int64),
		errors:          make(map[string]int64),
		errorClasses:    make(map[string]int64),
		workerProgress:  make(map[string]*pb.WorkerJobStatus),
		messageHist:     hdrhistogram.New(1, 60000000, 3),
		rawMessageHist:  hdrhistogram.New(1, 60000000, 3),
		scheduleLagHist: hdrhistogram.New(1, 60000000, 3),
		endpointStats:   make(map[string]*EndpointAggregator),
		rpsSnapshots:    make([]RPSSnapshot, 0, 32),
		deficitRPS:      deficitRPS,
	}
}

// ProcessBatch ingests, deduplicates, and merges a worker's EventBatch.
func (a *Aggregator) ProcessBatch(batch *pb.EventBatch) error {
	if batch == nil {
		return errors.NewClusterError("cannot process nil event batch", nil)
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	// 1. Verify job ID and epoch
	if batch.JobId != a.jobID {
		return errors.NewClusterError("batch job ID mismatch", nil)
	}
	if batch.Epoch < a.epoch {
		// Ignore stale epoch batches
		return nil
	}

	// 2. Sequence check & deduplication
	lastSeq, exists := a.lastSequences[batch.WorkerId]
	if exists {
		if batch.Sequence <= lastSeq {
			a.dupBatches++
			return nil // duplicate batch
		}
		if batch.Sequence > lastSeq+1 {
			a.lostBatches += (batch.Sequence - lastSeq - 1)
		}
	}
	a.lastSequences[batch.WorkerId] = batch.Sequence

	// 3. Merge counters
	for k, v := range batch.Counters {
		a.counters[k] += v
	}

	// 4. Merge error counts and error classes
	for k, v := range batch.Errors {
		a.errors[k] += v
	}
	for k, v := range batch.ErrorClasses {
		a.errorClasses[k] += v
	}

	// 5. Merge histograms
	if hData, ok := batch.Histograms["message"]; ok {
		MergeHistogramData(a.messageHist, hData)
	}
	if hData, ok := batch.Histograms["raw_message"]; ok {
		MergeHistogramData(a.rawMessageHist, hData)
	}
	if hData, ok := batch.Histograms["schedule_lag"]; ok {
		MergeHistogramData(a.scheduleLagHist, hData)
	}

	// 6. Merge per-endpoint metrics
	for op, epMetrics := range batch.Endpoints {
		ep, exists := a.endpointStats[op]
		if !exists {
			ep = newEndpointAggregator(op)
			a.endpointStats[op] = ep
		}
		ep.MessagesSent += epMetrics.MessagesSent
		ep.MessagesReceived += epMetrics.MessagesReceived
		ep.Errors += epMetrics.Errors
		MergeHistogramData(ep.MessageHist, epMetrics.Latency)
		MergeHistogramData(ep.RawMessageHist, epMetrics.RawLatency)
	}

	// 7. Update worker live progress
	sent := batch.Counters["messages_sent"]
	rcvd := batch.Counters["messages_received"]
	errs := batch.Counters["requests_failed_total"]

	ws, exists := a.workerProgress[batch.WorkerId]
	if !exists {
		ws = &pb.WorkerJobStatus{WorkerId: batch.WorkerId}
		a.workerProgress[batch.WorkerId] = ws
	}
	ws.MessagesSent += sent
	ws.MessagesReceived += rcvd
	ws.ErrorsCount += errs

	// 8. Update sliding window snapshot for live rate
	now := time.Now()
	totalSent := a.counters["messages_sent"]
	a.rpsSnapshots = append(a.rpsSnapshots, RPSSnapshot{Timestamp: now, Sent: totalSent})
	cutoff := now.Add(-1200 * time.Millisecond)
	keepIdx := 0
	for i, snap := range a.rpsSnapshots {
		if snap.Timestamp.After(cutoff) {
			keepIdx = i
			break
		}
	}
	if keepIdx > 0 {
		a.rpsSnapshots = a.rpsSnapshots[keepIdx:]
	}

	return nil
}

// ToMetricsSummary converts aggregated cluster data into Weftloom's standard metrics.Summary.
func (a *Aggregator) ToMetricsSummary(targetRPS int, duration time.Duration) metrics.Summary {
	a.mu.RLock()
	defer a.mu.RUnlock()

	sent := int(a.counters["messages_sent"])
	rcvd := int(a.counters["messages_received"])
	opened := int(a.counters["streams_opened"])
	closed := int(a.counters["streams_closed"])
	active := int(a.counters["active_streams"])

	durSec := duration.Seconds()
	if durSec <= 0 {
		durSec = 1.0
	}
	actualRPS := float64(sent) / durSec
	deviation := 0.0
	if targetRPS > 0 {
		deviation = ((actualRPS - float64(targetRPS)) / float64(targetRPS)) * 100.0
	}

	currentRPS := actualRPS
	if len(a.rpsSnapshots) >= 2 {
		first := a.rpsSnapshots[0]
		wDur := time.Since(first.Timestamp).Seconds()
		if wDur >= 0.05 {
			currentRPS = float64(sent-int(first.Sent)) / wDur
		}
	}

	totalErrors := 0
	for _, cnt := range a.errors {
		totalErrors += int(cnt)
	}

	successRate := 100.0
	if sent > 0 {
		successRate = (float64(sent-totalErrors) / float64(sent)) * 100.0
		if successRate < 0 {
			successRate = 0
		}
	}

	sum := metrics.Summary{
		RunID:            a.jobID,
		Duration:         duration,
		TargetRPS:        targetRPS,
		ActualRPS:        actualRPS,
		CurrentRPS:       currentRPS,
		Deviation:        deviation,
		StreamsOpened:    opened,
		StreamsClosed:    closed,
		ActiveStreams:    active,
		MessagesSent:     sent,
		MessagesReceived: rcvd,
		TotalErrors:      totalErrors,
		SuccessRate:      successRate,
		Errors:           make(map[string]int),
		ErrorClasses:     make(map[string]int),
		PerEndpoint:      make(map[string]metrics.EndpointSummary),
	}

	for k, v := range a.errors {
		sum.Errors[k] = int(v)
	}
	for k, v := range a.errorClasses {
		sum.ErrorClasses[k] = int(v)
	}

	for opName, ep := range a.endpointStats {
		epSum := metrics.EndpointSummary{
			Operation:        opName,
			MessagesSent:     int(ep.MessagesSent),
			MessagesReceived: int(ep.MessagesReceived),
			TotalErrors:      int(ep.Errors),
		}
		if ep.MessageHist.TotalCount() > 0 {
			epSum.MsgMin = time.Duration(ep.MessageHist.Min()) * time.Microsecond
			epSum.MsgMax = time.Duration(ep.MessageHist.Max()) * time.Microsecond
			epSum.MsgMean = time.Duration(ep.MessageHist.Mean()) * time.Microsecond
			epSum.MsgP50 = time.Duration(ep.MessageHist.ValueAtQuantile(50.0)) * time.Microsecond
			epSum.MsgP90 = time.Duration(ep.MessageHist.ValueAtQuantile(90.0)) * time.Microsecond
			epSum.MsgP95 = time.Duration(ep.MessageHist.ValueAtQuantile(95.0)) * time.Microsecond
			epSum.MsgP99 = time.Duration(ep.MessageHist.ValueAtQuantile(99.0)) * time.Microsecond
		}
		sum.PerEndpoint[opName] = epSum
	}

	if a.messageHist.TotalCount() > 0 {
		sum.MsgMin = time.Duration(a.messageHist.Min()) * time.Microsecond
		sum.MsgMax = time.Duration(a.messageHist.Max()) * time.Microsecond
		sum.MsgMean = time.Duration(a.messageHist.Mean()) * time.Microsecond
		sum.MsgP50 = time.Duration(a.messageHist.ValueAtQuantile(50.0)) * time.Microsecond
		sum.MsgP90 = time.Duration(a.messageHist.ValueAtQuantile(90.0)) * time.Microsecond
		sum.MsgP95 = time.Duration(a.messageHist.ValueAtQuantile(95.0)) * time.Microsecond
		sum.MsgP99 = time.Duration(a.messageHist.ValueAtQuantile(99.0)) * time.Microsecond
		sum.MsgP999 = time.Duration(a.messageHist.ValueAtQuantile(99.9)) * time.Microsecond
	}

	if a.rawMessageHist.TotalCount() > 0 {
		sum.RawMsgMin = time.Duration(a.rawMessageHist.Min()) * time.Microsecond
		sum.RawMsgMax = time.Duration(a.rawMessageHist.Max()) * time.Microsecond
		sum.RawMsgMean = time.Duration(a.rawMessageHist.Mean()) * time.Microsecond
		sum.RawMsgP50 = time.Duration(a.rawMessageHist.ValueAtQuantile(50.0)) * time.Microsecond
		sum.RawMsgP90 = time.Duration(a.rawMessageHist.ValueAtQuantile(90.0)) * time.Microsecond
		sum.RawMsgP95 = time.Duration(a.rawMessageHist.ValueAtQuantile(95.0)) * time.Microsecond
		sum.RawMsgP99 = time.Duration(a.rawMessageHist.ValueAtQuantile(99.0)) * time.Microsecond
		sum.RawMsgP999 = time.Duration(a.rawMessageHist.ValueAtQuantile(99.9)) * time.Microsecond
	}

	if a.scheduleLagHist.TotalCount() > 0 {
		sum.ScheduleLagP95 = time.Duration(a.scheduleLagHist.ValueAtQuantile(95.0)) * time.Microsecond
		sum.ScheduleLagMax = time.Duration(a.scheduleLagHist.Max()) * time.Microsecond
	}

	return sum
}

// ToSummaryReport formats aggregated cluster data into the protobuf SummaryReport structure.
func (a *Aggregator) ToSummaryReport(targetRPS int64, duration time.Duration) *pb.SummaryReport {
	mSum := a.ToMetricsSummary(int(targetRPS), duration)

	rep := &pb.SummaryReport{
		RunId:                a.jobID,
		DurationMs:           duration.Milliseconds(),
		TargetRps:            targetRPS,
		ActualRps:            mSum.ActualRPS,
		CurrentRps:           mSum.CurrentRPS,
		RpsDeviationPercent:  mSum.Deviation,
		StreamsOpened:        int64(mSum.StreamsOpened),
		StreamsClosed:        int64(mSum.StreamsClosed),
		ActiveStreams:        int64(mSum.ActiveStreams),
		MessagesSent:         int64(mSum.MessagesSent),
		MessagesReceived:     int64(mSum.MessagesReceived),
		TotalErrors:          int64(mSum.TotalErrors),
		SuccessRate:          mSum.SuccessRate,
		LatencyMinMicros:     mSum.MsgMin.Microseconds(),
		LatencyMeanMicros:    mSum.MsgMean.Microseconds(),
		LatencyP50Micros:     mSum.MsgP50.Microseconds(),
		LatencyP90Micros:     mSum.MsgP90.Microseconds(),
		LatencyP95Micros:     mSum.MsgP95.Microseconds(),
		LatencyP99Micros:     mSum.MsgP99.Microseconds(),
		LatencyP999Micros:    mSum.MsgP999.Microseconds(),
		LatencyMaxMicros:     mSum.MsgMax.Microseconds(),
		RawLatencyMinMicros:  mSum.RawMsgMin.Microseconds(),
		RawLatencyMeanMicros: mSum.RawMsgMean.Microseconds(),
		RawLatencyP50Micros:  mSum.RawMsgP50.Microseconds(),
		RawLatencyP90Micros:  mSum.RawMsgP90.Microseconds(),
		RawLatencyP95Micros:  mSum.RawMsgP95.Microseconds(),
		RawLatencyP99Micros:  mSum.RawMsgP99.Microseconds(),
		RawLatencyP999Micros: mSum.RawMsgP999.Microseconds(),
		RawLatencyMaxMicros:  mSum.RawMsgMax.Microseconds(),
		ScheduleLagP95Micros: mSum.ScheduleLagP95.Microseconds(),
		ScheduleLagMaxMicros: mSum.ScheduleLagMax.Microseconds(),
		Errors:               make(map[string]int64),
		ErrorClasses:         make(map[string]int64),
		PerEndpoint:          make(map[string]*pb.EndpointMetrics),
		LostBatches:          a.lostBatches,
		CapacityDeficitRps:   a.deficitRPS,
	}

	for k, v := range mSum.Errors {
		rep.Errors[k] = int64(v)
	}
	for k, v := range mSum.ErrorClasses {
		rep.ErrorClasses[k] = int64(v)
	}

	for op, ep := range a.endpointStats {
		rep.PerEndpoint[op] = &pb.EndpointMetrics{
			Operation:        op,
			MessagesSent:     ep.MessagesSent,
			MessagesReceived: ep.MessagesReceived,
			Errors:           ep.Errors,
			Latency:          SerializeHistogram(ep.MessageHist),
			RawLatency:       SerializeHistogram(ep.RawMessageHist),
		}
	}

	return rep
}
