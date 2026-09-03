package metrics

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestCollectorBasic(t *testing.T) {
	c := NewCollector()
	c.TargetRPS = 1000

	c.RecordStreamOpened(10 * time.Millisecond)
	c.RecordMessageSent()
	c.RecordMessageReceived()
	c.RecordRawLatency(5 * time.Millisecond)
	c.RecordMessageLatency(8 * time.Millisecond)
	c.RecordStreamClosed(20 * time.Millisecond)

	c.RecordError(errors.New("connection reset"))

	sum := c.Calculate()
	if sum.MessagesSent != 1 {
		t.Errorf("expected MessagesSent=1, got %d", sum.MessagesSent)
	}
	if sum.MessagesReceived != 1 {
		t.Errorf("expected MessagesReceived=1, got %d", sum.MessagesReceived)
	}
	if sum.TotalErrors != 1 {
		t.Errorf("expected TotalErrors=1, got %d", sum.TotalErrors)
	}
	if sum.StreamsOpened != 1 {
		t.Errorf("expected StreamsOpened=1, got %d", sum.StreamsOpened)
	}
	if sum.StreamsClosed != 1 {
		t.Errorf("expected StreamsClosed=1, got %d", sum.StreamsClosed)
	}
	if sum.MsgMin <= 0 || sum.RawMsgMin <= 0 {
		t.Errorf("expected positive latencies recorded, got msg=%v raw=%v", sum.MsgMin, sum.RawMsgMin)
	}
}

func TestCollectorConcurrency(t *testing.T) {
	c := NewCollector()
	var wg sync.WaitGroup

	numGoroutines := 50
	opsPerGoroutine := 1000

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				c.RecordMessageSent()
				c.RecordMessageReceived()
				c.RecordRawLatency(100 * time.Microsecond)
				c.RecordMessageLatency(120 * time.Microsecond)
			}
		}()
	}

	wg.Wait()
	sum := c.Calculate()

	expectedCount := numGoroutines * opsPerGoroutine
	if sum.MessagesSent != expectedCount {
		t.Errorf("expected %d sent messages, got %d", expectedCount, sum.MessagesSent)
	}
	if sum.MessagesReceived != expectedCount {
		t.Errorf("expected %d received messages, got %d", expectedCount, sum.MessagesReceived)
	}
}

func BenchmarkCollectorRecord(b *testing.B) {
	c := NewCollector()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.RecordMessageSent()
			c.RecordMessageReceived()
			c.RecordRawLatency(50 * time.Microsecond)
			c.RecordMessageLatency(60 * time.Microsecond)
		}
	})
}