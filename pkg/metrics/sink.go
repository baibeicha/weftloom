package metrics

import "time"

// EventSink defines the interface for recording load test events.
// It abstracts collection mechanics away from protocol transports.
type EventSink interface {
	RecordStreamOpened(latency time.Duration)
	RecordMessageSent()
	RecordMessageReceived()
	RecordMessageLatency(correctedLatency time.Duration)
	RecordRawLatency(rawLatency time.Duration)
	RecordStreamClosed(duration time.Duration)
	RecordError(err error)
	RecordScheduleLag(lag time.Duration)
}
