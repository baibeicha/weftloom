package worker

import (
	"errors"
	"testing"
	"time"
)

func TestMetricBuffer_FlushCountersAndHistograms(t *testing.T) {
	buf := NewMetricBuffer("job-1", "w1", 1)

	buf.RecordStreamOpened(time.Millisecond)
	buf.RecordMessageSent()
	buf.RecordMessageSent()
	buf.RecordMessageReceived()
	buf.RecordMessageLatency(15 * time.Millisecond)
	buf.RecordRawLatency(12 * time.Millisecond)
	buf.RecordScheduleLag(5 * time.Millisecond)
	buf.RecordError(errors.New("timeout"))
	buf.RecordStreamClosed(20 * time.Millisecond)

	b1 := buf.Flush()
	if b1.Sequence != 1 {
		t.Fatalf("expected sequence 1, got %d", b1.Sequence)
	}
	if b1.Counters["messages_sent"] != 2 {
		t.Fatalf("expected 2 sent, got %d", b1.Counters["messages_sent"])
	}
	if b1.Counters["messages_received"] != 1 {
		t.Fatalf("expected 1 rcvd, got %d", b1.Counters["messages_received"])
	}
	if b1.Counters["requests_failed_total"] != 1 {
		t.Fatalf("expected 1 failed, got %d", b1.Counters["requests_failed_total"])
	}

	// After flush, counters should be reset
	b2 := buf.Flush()
	if b2.Sequence != 2 {
		t.Fatalf("expected sequence 2, got %d", b2.Sequence)
	}
	if b2.Counters["messages_sent"] != 0 {
		t.Fatalf("expected 0 sent after flush, got %d", b2.Counters["messages_sent"])
	}
}
