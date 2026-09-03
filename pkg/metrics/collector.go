package metrics

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/google/uuid"
)

// EndpointCollector stores latency metrics for a specific operation or endpoint.
type EndpointCollector struct {
	Operation        string
	MessagesSent     int
	MessagesReceived int
	Errors           int
	MessageHist      *hdrhistogram.Histogram
	RawMessageHist   *hdrhistogram.Histogram
}

func NewEndpointCollector(op string) *EndpointCollector {
	return &EndpointCollector{
		Operation:      op,
		MessageHist:    hdrhistogram.New(1, 60000000, 3),
		RawMessageHist: hdrhistogram.New(1, 60000000, 3),
	}
}

type Collector struct {
	mu sync.Mutex

	RunID     string
	StartTime time.Time
	EndTime   time.Time
	TargetRPS int

	// Stream stats
	StreamsOpened  int64
	StreamsClosed  int64
	ActiveStreams  int64
	StreamOpenHist *hdrhistogram.Histogram

	// Message stats (Corrected for Coordinated Omission)
	MessagesSent     int64
	MessagesReceived int64
	MessageHist      *hdrhistogram.Histogram

	// Raw message latency stats (Uncorrected network/server execution time)
	RawMessageHist *hdrhistogram.Histogram

	// Schedule lag histogram
	ScheduleLagHist *hdrhistogram.Histogram

	// Errors
	Errors       map[string]int
	ErrorClasses map[string]int

	// Per-endpoint metrics
	EndpointStats map[string]*EndpointCollector

	// Sliding-window snapshots for 1-second real-time RPS
	RPSSnapshots []RPSSnapshot
}

type RPSSnapshot struct {
	Timestamp time.Time
	Sent      int64
}

func NewCollector() *Collector {
	return &Collector{
		RunID:           uuid.NewString(),
		StartTime:       time.Now(),
		StreamOpenHist:  hdrhistogram.New(1, 60000000, 3),
		MessageHist:     hdrhistogram.New(1, 60000000, 3),
		RawMessageHist:  hdrhistogram.New(1, 60000000, 3),
		ScheduleLagHist: hdrhistogram.New(1, 60000000, 3),
		Errors:          make(map[string]int),
		ErrorClasses:    make(map[string]int),
		EndpointStats:   make(map[string]*EndpointCollector),
		RPSSnapshots:    make([]RPSSnapshot, 0, 32),
	}
}

var _ EventSink = (*Collector)(nil)

func (c *Collector) RecordStreamOpened(latency time.Duration) {
	atomic.AddInt64(&c.StreamsOpened, 1)
	atomic.AddInt64(&c.ActiveStreams, 1)
	micros := boundMicros(latency)
	c.mu.Lock()
	_ = c.StreamOpenHist.RecordValue(micros)
	c.mu.Unlock()
}

func (c *Collector) RecordMessageSent() {
	atomic.AddInt64(&c.MessagesSent, 1)
}

func (c *Collector) RecordMessageReceived() {
	atomic.AddInt64(&c.MessagesReceived, 1)
}

func (c *Collector) RecordMessageLatency(latency time.Duration) {
	micros := boundMicros(latency)
	c.mu.Lock()
	_ = c.MessageHist.RecordValue(micros)
	c.mu.Unlock()
}

func (c *Collector) RecordRawLatency(latency time.Duration) {
	micros := boundMicros(latency)
	c.mu.Lock()
	_ = c.RawMessageHist.RecordValue(micros)
	c.mu.Unlock()
}

func (c *Collector) RecordScheduleLag(lag time.Duration) {
	micros := boundMicros(lag)
	c.mu.Lock()
	_ = c.ScheduleLagHist.RecordValue(micros)
	c.mu.Unlock()
}

func (c *Collector) RecordStreamClosed(duration time.Duration) {
	atomic.AddInt64(&c.StreamsClosed, 1)
	atomic.AddInt64(&c.ActiveStreams, -1)
}

func (c *Collector) RecordEndpointLatency(operation string, latency, rawLatency time.Duration, isErr bool) {
	if operation == "" {
		operation = "default"
	}
	micros := boundMicros(latency)
	rawMicros := boundMicros(rawLatency)

	c.mu.Lock()
	defer c.mu.Unlock()

	ep, exists := c.EndpointStats[operation]
	if !exists {
		ep = NewEndpointCollector(operation)
		c.EndpointStats[operation] = ep
	}

	ep.MessagesSent++
	if isErr {
		ep.Errors++
	} else {
		ep.MessagesReceived++
		_ = ep.MessageHist.RecordValue(micros)
		_ = ep.RawMessageHist.RecordValue(rawMicros)
	}
}

func (c *Collector) ConsumeEvent(event MetricEvent) {
	switch event.Type {
	case EventStreamOpened:
		c.RecordStreamOpened(event.Latency)
	case EventStreamClosed:
		c.RecordStreamClosed(event.Latency)
	case EventMessageSent:
		c.RecordMessageSent()
	case EventMessageReceived:
		c.RecordMessageReceived()
	case EventMessageLatency:
		if event.Latency > 0 {
			c.RecordMessageLatency(event.Latency)
		}
		if event.RawLatency > 0 {
			c.RecordRawLatency(event.RawLatency)
		}
		if event.Operation != "" {
			c.RecordEndpointLatency(event.Operation, event.Latency, event.RawLatency, event.Error != nil)
		}
	case EventScheduleLag:
		c.RecordScheduleLag(event.ScheduleLag)
	case EventError:
		c.RecordError(event.Error)
		if event.Operation != "" {
			c.RecordEndpointLatency(event.Operation, event.Latency, event.RawLatency, true)
		}
	}
}

func (c *Collector) RecordError(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	errMsg := err.Error()
	c.Errors[errMsg]++

	// Classify error
	errLower := strings.ToLower(errMsg)
	switch {
	case strings.Contains(errLower, "timeout") || strings.Contains(errLower, "deadline"):
		c.ErrorClasses["TIMEOUT"]++
	case strings.Contains(errLower, "connection refused") || strings.Contains(errLower, "dial tcp") || strings.Contains(errLower, "broken pipe"):
		c.ErrorClasses["NETWORK"]++
	case strings.Contains(errLower, "status 4") || strings.Contains(errLower, "unauthenticated") || strings.Contains(errLower, "permission denied"):
		c.ErrorClasses["CLIENT_ERROR"]++
	case strings.Contains(errLower, "status 5") || strings.Contains(errLower, "internal") || strings.Contains(errLower, "unavailable"):
		c.ErrorClasses["SERVER_ERROR"]++
	default:
		c.ErrorClasses["OTHER"]++
	}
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

// EndpointSummary aggregates metrics for a specific operation or endpoint.
type EndpointSummary struct {
	Operation        string        `json:"operation"`
	MessagesSent     int           `json:"messages_sent"`
	MessagesReceived int           `json:"messages_received"`
	TotalErrors      int           `json:"total_errors"`
	MsgMin           time.Duration `json:"latency_min"`
	MsgMean          time.Duration `json:"latency_mean"`
	MsgP50           time.Duration `json:"latency_p50"`
	MsgP90           time.Duration `json:"latency_p90"`
	MsgP95           time.Duration `json:"latency_p95"`
	MsgP99           time.Duration `json:"latency_p99"`
	MsgMax           time.Duration `json:"latency_max"`
}

type Summary struct {
	RunID      string        `json:"run_id"`
	Duration   time.Duration `json:"duration"`
	TargetRPS  int           `json:"target_rps"`
	ActualRPS  float64       `json:"actual_rps"`
	CurrentRPS float64       `json:"current_rps"`
	Deviation  float64       `json:"rps_deviation_percent"`

	// Streams
	StreamsOpened int `json:"streams_opened"`
	StreamsClosed int `json:"streams_closed"`
	ActiveStreams int `json:"active_streams"`

	// Messages
	MessagesSent     int     `json:"messages_sent"`
	MessagesReceived int     `json:"messages_received"`
	TotalErrors      int     `json:"total_errors"`
	SuccessRate      float64 `json:"success_rate"`

	// Corrected Latencies (accounting for Coordinated Omission queue delay)
	MsgMin  time.Duration `json:"latency_min"`
	MsgMean time.Duration `json:"latency_mean"`
	MsgP50  time.Duration `json:"latency_p50"`
	MsgP90  time.Duration `json:"latency_p90"`
	MsgP95  time.Duration `json:"latency_p95"`
	MsgP99  time.Duration `json:"latency_p99"`
	MsgP999 time.Duration `json:"latency_p999"`
	MsgMax  time.Duration `json:"latency_max"`

	// Raw Latencies (pure wire/server execution time)
	RawMsgMin  time.Duration `json:"raw_latency_min"`
	RawMsgMean time.Duration `json:"raw_latency_mean"`
	RawMsgP50  time.Duration `json:"raw_latency_p50"`
	RawMsgP90  time.Duration `json:"raw_latency_p90"`
	RawMsgP95  time.Duration `json:"raw_latency_p95"`
	RawMsgP99  time.Duration `json:"raw_latency_p99"`
	RawMsgP999 time.Duration `json:"raw_latency_p999"`
	RawMsgMax  time.Duration `json:"raw_latency_max"`

	// Schedule lag (overload indicator)
	ScheduleLagP95 time.Duration `json:"schedule_lag_p95"`
	ScheduleLagMax time.Duration `json:"schedule_lag_max"`

	Errors       map[string]int             `json:"errors"`
	ErrorClasses map[string]int             `json:"error_classes"`
	PerEndpoint  map[string]EndpointSummary `json:"per_endpoint,omitempty"`
}

func (c *Collector) Calculate() Summary {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	dur := now.Sub(c.StartTime)
	if !c.EndTime.IsZero() {
		dur = c.EndTime.Sub(c.StartTime)
	}
	if dur <= 0 {
		dur = time.Millisecond
	}

	sent := int(atomic.LoadInt64(&c.MessagesSent))
	rcvd := int(atomic.LoadInt64(&c.MessagesReceived))
	opened := int(atomic.LoadInt64(&c.StreamsOpened))
	closed := int(atomic.LoadInt64(&c.StreamsClosed))
	active := int(atomic.LoadInt64(&c.ActiveStreams))

	actualRPS := float64(sent) / dur.Seconds()
	deviation := 0.0
	if c.TargetRPS > 0 {
		deviation = ((actualRPS - float64(c.TargetRPS)) / float64(c.TargetRPS)) * 100.0
	}

	c.RPSSnapshots = append(c.RPSSnapshots, RPSSnapshot{Timestamp: now, Sent: int64(sent)})
	cutoff := now.Add(-1200 * time.Millisecond)
	keepIdx := 0
	for i, snap := range c.RPSSnapshots {
		if snap.Timestamp.After(cutoff) {
			keepIdx = i
			break
		}
	}
	if keepIdx > 0 {
		c.RPSSnapshots = c.RPSSnapshots[keepIdx:]
	}

	currentRPS := actualRPS
	if len(c.RPSSnapshots) >= 2 {
		oldest := c.RPSSnapshots[0]
		wDur := now.Sub(oldest.Timestamp).Seconds()
		if wDur >= 0.05 {
			currentRPS = float64(int64(sent)-oldest.Sent) / wDur
		}
	}

	totalErrors := 0
	for _, cnt := range c.Errors {
		totalErrors += cnt
	}

	successRate := 100.0
	if sent > 0 {
		successRate = (float64(sent-totalErrors) / float64(sent)) * 100.0
		if successRate < 0 {
			successRate = 0
		}
	}

	sum := Summary{
		RunID:            c.RunID,
		Duration:         dur,
		TargetRPS:        c.TargetRPS,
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
		PerEndpoint:      make(map[string]EndpointSummary),
	}

	for k, v := range c.Errors {
		sum.Errors[k] = v
	}
	for k, v := range c.ErrorClasses {
		sum.ErrorClasses[k] = v
	}

	for opName, ep := range c.EndpointStats {
		epSummary := EndpointSummary{
			Operation:        opName,
			MessagesSent:     ep.MessagesSent,
			MessagesReceived: ep.MessagesReceived,
			TotalErrors:      ep.Errors,
		}
		if ep.MessageHist.TotalCount() > 0 {
			epSummary.MsgMin = time.Duration(ep.MessageHist.Min()) * time.Microsecond
			epSummary.MsgMax = time.Duration(ep.MessageHist.Max()) * time.Microsecond
			epSummary.MsgMean = time.Duration(ep.MessageHist.Mean()) * time.Microsecond
			epSummary.MsgP50 = time.Duration(ep.MessageHist.ValueAtQuantile(50.0)) * time.Microsecond
			epSummary.MsgP90 = time.Duration(ep.MessageHist.ValueAtQuantile(90.0)) * time.Microsecond
			epSummary.MsgP95 = time.Duration(ep.MessageHist.ValueAtQuantile(95.0)) * time.Microsecond
			epSummary.MsgP99 = time.Duration(ep.MessageHist.ValueAtQuantile(99.0)) * time.Microsecond
		}
		sum.PerEndpoint[opName] = epSummary
	}

	if c.MessageHist.TotalCount() > 0 {
		sum.MsgMin = time.Duration(c.MessageHist.Min()) * time.Microsecond
		sum.MsgMax = time.Duration(c.MessageHist.Max()) * time.Microsecond
		sum.MsgMean = time.Duration(c.MessageHist.Mean()) * time.Microsecond
		sum.MsgP50 = time.Duration(c.MessageHist.ValueAtQuantile(50.0)) * time.Microsecond
		sum.MsgP90 = time.Duration(c.MessageHist.ValueAtQuantile(90.0)) * time.Microsecond
		sum.MsgP95 = time.Duration(c.MessageHist.ValueAtQuantile(95.0)) * time.Microsecond
		sum.MsgP99 = time.Duration(c.MessageHist.ValueAtQuantile(99.0)) * time.Microsecond
		sum.MsgP999 = time.Duration(c.MessageHist.ValueAtQuantile(99.9)) * time.Microsecond
	}

	if c.RawMessageHist.TotalCount() > 0 {
		sum.RawMsgMin = time.Duration(c.RawMessageHist.Min()) * time.Microsecond
		sum.RawMsgMax = time.Duration(c.RawMessageHist.Max()) * time.Microsecond
		sum.RawMsgMean = time.Duration(c.RawMessageHist.Mean()) * time.Microsecond
		sum.RawMsgP50 = time.Duration(c.RawMessageHist.ValueAtQuantile(50.0)) * time.Microsecond
		sum.RawMsgP90 = time.Duration(c.RawMessageHist.ValueAtQuantile(90.0)) * time.Microsecond
		sum.RawMsgP95 = time.Duration(c.RawMessageHist.ValueAtQuantile(95.0)) * time.Microsecond
		sum.RawMsgP99 = time.Duration(c.RawMessageHist.ValueAtQuantile(99.0)) * time.Microsecond
		sum.RawMsgP999 = time.Duration(c.RawMessageHist.ValueAtQuantile(99.9)) * time.Microsecond
	}

	if c.ScheduleLagHist.TotalCount() > 0 {
		sum.ScheduleLagP95 = time.Duration(c.ScheduleLagHist.ValueAtQuantile(95.0)) * time.Microsecond
		sum.ScheduleLagMax = time.Duration(c.ScheduleLagHist.Max()) * time.Microsecond
	}

	return sum
}

func (s Summary) PrintConsole() {
	s.PrintConsoleTo(os.Stdout)
}

func (s Summary) PrintConsoleTo(w io.Writer) {
	fmt.Fprintf(w, "\n==================== WEFTLOOM LOAD REPORT ====================\n")
	fmt.Fprintf(w, "Run ID:     %s\n", s.RunID)
	fmt.Fprintf(w, "Duration:   %v\n", s.Duration.Round(time.Millisecond))
	if s.TargetRPS > 0 {
		fmt.Fprintf(w, "Target RPS: %d | Actual RPS: %.2f (deviation: %+.1f%%)\n", s.TargetRPS, s.ActualRPS, s.Deviation)
	} else {
		fmt.Fprintf(w, "Actual RPS: %.2f (unlimited rate)\n", s.ActualRPS)
	}
	fmt.Fprintf(w, "Success:    %.2f%% (sent: %d, rcvd: %d, errs: %d)\n", s.SuccessRate, s.MessagesSent, s.MessagesReceived, s.TotalErrors)

	if s.StreamsOpened > 0 {
		fmt.Fprintf(w, "\nStreams:\n")
		fmt.Fprintf(w, "  Opened: %d | Closed: %d | Active: %d\n", s.StreamsOpened, s.StreamsClosed, s.ActiveStreams)
	}

	fmt.Fprintf(w, "\nLatency Distribution (Corrected vs Raw):\n")
	fmt.Fprintf(w, "  Percentile       Corrected (with CO)       Raw (Wire/Server)\n")
	fmt.Fprintf(w, "  p50:             %-25v %v\n", s.MsgP50, s.RawMsgP50)
	fmt.Fprintf(w, "  p90:             %-25v %v\n", s.MsgP90, s.RawMsgP90)
	fmt.Fprintf(w, "  p95:             %-25v %v\n", s.MsgP95, s.RawMsgP95)
	fmt.Fprintf(w, "  p99:             %-25v %v\n", s.MsgP99, s.RawMsgP99)
	fmt.Fprintf(w, "  p99.9:           %-25v %v\n", s.MsgP999, s.RawMsgP999)
	fmt.Fprintf(w, "  Min / Max:       %v / %v (Mean: %v)\n", s.MsgMin, s.MsgMax, s.MsgMean)

	if len(s.PerEndpoint) > 0 {
		fmt.Fprintf(w, "\nPer-Endpoint Breakdown:\n")
		fmt.Fprintf(w, "  %-30s %-10s %-10s %-10s %-12s %-12s\n", "Endpoint", "Sent", "Rcvd", "Errs", "p50", "p99")
		for op, ep := range s.PerEndpoint {
			fmt.Fprintf(w, "  %-30s %-10d %-10d %-10d %-12v %-12v\n",
				op, ep.MessagesSent, ep.MessagesReceived, ep.TotalErrors, ep.MsgP50, ep.MsgP99)
		}
	}

	if s.ScheduleLagP95 > 10*time.Millisecond {
		fmt.Fprintf(w, "\n[WARNING] Schedule Lag p95: %v (Generator could not keep pace with target RPS!)\n", s.ScheduleLagP95)
	}

	if s.TotalErrors > 0 {
		fmt.Fprintf(w, "\nError Breakdown (%d total):\n", s.TotalErrors)
		for class, cnt := range s.ErrorClasses {
			fmt.Fprintf(w, "  [%s]: %d\n", class, cnt)
		}
		fmt.Fprintf(w, "Top Error Messages:\n")
		for errStr, count := range s.Errors {
			fmt.Fprintf(w, "  [%d] %s\n", count, errStr)
		}
	}
	fmt.Fprintf(w, "==============================================================\n")
}
