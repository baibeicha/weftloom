package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

// MetricEventType identifies the type of telemetry event.
type MetricEventType int

const (
	EventStreamOpened MetricEventType = iota
	EventStreamClosed
	EventMessageSent
	EventMessageReceived
	EventMessageLatency
	EventScheduleLag
	EventError
)

// MetricEvent represents a discrete telemetry measurement produced during execution.
type MetricEvent struct {
	Type             MetricEventType
	Operation        string
	Latency          time.Duration
	RawLatency       time.Duration
	ScheduleLag      time.Duration
	Error            error
	ErrorClass       string
	Timestamp        time.Time
}

// EventHandler receives metric events asynchronously.
type EventHandler func(event MetricEvent)

// MetricEventBus is a high-throughput, non-blocking Pub/Sub bus for decoupling workers and metric sinks.
type MetricEventBus struct {
	mu          sync.RWMutex
	subscribers []EventHandler
	queue       chan MetricEvent
	closed      int32
	wg          sync.WaitGroup
}

// NewMetricEventBus creates a new Pub/Sub event bus with a buffered channel.
func NewMetricEventBus(bufferSize int) *MetricEventBus {
	if bufferSize <= 0 {
		bufferSize = 65536
	}
	bus := &MetricEventBus{
		subscribers: make([]EventHandler, 0),
		queue:       make(chan MetricEvent, bufferSize),
	}
	bus.start()
	return bus
}

func (b *MetricEventBus) start() {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		for event := range b.queue {
			b.mu.RLock()
			subs := b.subscribers
			for _, handler := range subs {
				handler(event)
			}
			b.mu.RUnlock()
		}
	}()
}

// Subscribe registers an event handler.
func (b *MetricEventBus) Subscribe(handler EventHandler) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subscribers = append(b.subscribers, handler)
}

// Publish emits an event into the bus. If the bus is full, it drops or queues non-blockingly.
func (b *MetricEventBus) Publish(event MetricEvent) {
	if atomic.LoadInt32(&b.closed) == 1 {
		return
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}
	select {
	case b.queue <- event:
	default:
		// Queue full under extreme stress - fallback to direct sync dispatch to avoid losing critical metrics
		b.mu.RLock()
		for _, handler := range b.subscribers {
			handler(event)
		}
		b.mu.RUnlock()
	}
}

// Close stops the event bus and flushes queued events.
func (b *MetricEventBus) Close() error {
	if atomic.CompareAndSwapInt32(&b.closed, 0, 1) {
		close(b.queue)
		b.wg.Wait()
	}
	return nil
}

// BusEventSink adapts an EventSink around a MetricEventBus for a specific operation.
type BusEventSink struct {
	bus       *MetricEventBus
	operation string
}

// NewBusEventSink creates a new EventSink that routes all measurements to the bus.
func NewBusEventSink(bus *MetricEventBus, operation string) *BusEventSink {
	return &BusEventSink{
		bus:       bus,
		operation: operation,
	}
}

func (s *BusEventSink) RecordStreamOpened(latency time.Duration) {
	s.bus.Publish(MetricEvent{
		Type:      EventStreamOpened,
		Operation: s.operation,
		Latency:   latency,
	})
}

func (s *BusEventSink) RecordMessageSent() {
	s.bus.Publish(MetricEvent{
		Type:      EventMessageSent,
		Operation: s.operation,
	})
}

func (s *BusEventSink) RecordMessageReceived() {
	s.bus.Publish(MetricEvent{
		Type:      EventMessageReceived,
		Operation: s.operation,
	})
}

func (s *BusEventSink) RecordMessageLatency(correctedLatency time.Duration) {
	s.bus.Publish(MetricEvent{
		Type:      EventMessageLatency,
		Operation: s.operation,
		Latency:   correctedLatency,
	})
}

func (s *BusEventSink) RecordRawLatency(rawLatency time.Duration) {
	s.bus.Publish(MetricEvent{
		Type:       EventMessageLatency,
		Operation:  s.operation,
		RawLatency: rawLatency,
	})
}

func (s *BusEventSink) RecordStreamClosed(duration time.Duration) {
	s.bus.Publish(MetricEvent{
		Type:      EventStreamClosed,
		Operation: s.operation,
		Latency:   duration,
	})
}

func (s *BusEventSink) RecordError(err error) {
	s.bus.Publish(MetricEvent{
		Type:      EventError,
		Operation: s.operation,
		Error:     err,
	})
}

func (s *BusEventSink) RecordScheduleLag(lag time.Duration) {
	s.bus.Publish(MetricEvent{
		Type:        EventScheduleLag,
		Operation:   s.operation,
		ScheduleLag: lag,
	})
}
