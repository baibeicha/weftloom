package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

// ShardedCollector maintains multiple independent Collector instances
// and merges them upon calculation to eliminate mutex contention under high throughput.
type ShardedCollector struct {
	shards       []*Collector
	num          int
	mu           sync.RWMutex
	rpsSnapshots []RPSSnapshot
}

func NewShardedCollector(numShards int) *ShardedCollector {
	if numShards <= 0 {
		numShards = 16
	}
	shards := make([]*Collector, numShards)
	for i := 0; i < numShards; i++ {
		shards[i] = NewCollector()
	}
	return &ShardedCollector{
		shards:       shards,
		num:          numShards,
		rpsSnapshots: make([]RPSSnapshot, 0, 32),
	}
}

func (s *ShardedCollector) GetShard(index int) *Collector {
	return s.shards[index%s.num]
}

func (s *ShardedCollector) Calculate() Summary {
	s.mu.Lock()
	defer s.mu.Unlock()

	merged := NewCollector()
	if len(s.shards) > 0 {
		merged.RunID = s.shards[0].RunID
		merged.StartTime = s.shards[0].StartTime
		merged.TargetRPS = s.shards[0].TargetRPS
	}

	for _, shard := range s.shards {
		shard.mu.Lock()
		merged.StreamsOpened += atomic.LoadInt64(&shard.StreamsOpened)
		merged.StreamsClosed += atomic.LoadInt64(&shard.StreamsClosed)
		merged.ActiveStreams += atomic.LoadInt64(&shard.ActiveStreams)
		merged.MessagesSent += atomic.LoadInt64(&shard.MessagesSent)
		merged.MessagesReceived += atomic.LoadInt64(&shard.MessagesReceived)

		if shard.StreamOpenHist.TotalCount() > 0 {
			merged.StreamOpenHist.Merge(shard.StreamOpenHist)
		}
		if shard.MessageHist.TotalCount() > 0 {
			merged.MessageHist.Merge(shard.MessageHist)
		}
		if shard.RawMessageHist.TotalCount() > 0 {
			merged.RawMessageHist.Merge(shard.RawMessageHist)
		}
		if shard.ScheduleLagHist.TotalCount() > 0 {
			merged.ScheduleLagHist.Merge(shard.ScheduleLagHist)
		}

		for k, v := range shard.Errors {
			merged.Errors[k] += v
		}
		for k, v := range shard.ErrorClasses {
			merged.ErrorClasses[k] += v
		}

		for op, ep := range shard.EndpointStats {
			mep, exists := merged.EndpointStats[op]
			if !exists {
				mep = NewEndpointCollector(op)
				merged.EndpointStats[op] = mep
			}
			mep.MessagesSent += ep.MessagesSent
			mep.MessagesReceived += ep.MessagesReceived
			mep.Errors += ep.Errors
			if ep.MessageHist.TotalCount() > 0 {
				mep.MessageHist.Merge(ep.MessageHist)
			}
			if ep.RawMessageHist.TotalCount() > 0 {
				mep.RawMessageHist.Merge(ep.RawMessageHist)
			}
		}

		if !shard.EndTime.IsZero() && (merged.EndTime.IsZero() || shard.EndTime.After(merged.EndTime)) {
			merged.EndTime = shard.EndTime
		}
		shard.mu.Unlock()
	}

	sum := merged.Calculate()
	now := time.Now()
	s.rpsSnapshots = append(s.rpsSnapshots, RPSSnapshot{Timestamp: now, Sent: int64(sum.MessagesSent)})
	cutoff := now.Add(-1200 * time.Millisecond)
	keepIdx := 0
	for i, snap := range s.rpsSnapshots {
		if snap.Timestamp.After(cutoff) {
			keepIdx = i
			break
		}
	}
	if keepIdx > 0 {
		s.rpsSnapshots = s.rpsSnapshots[keepIdx:]
	}
	if len(s.rpsSnapshots) >= 2 {
		oldest := s.rpsSnapshots[0]
		wDur := now.Sub(oldest.Timestamp).Seconds()
		if wDur >= 0.05 {
			sum.CurrentRPS = float64(int64(sum.MessagesSent)-oldest.Sent) / wDur
		}
	}

	return sum
}

func (s *ShardedCollector) RecordStreamOpened(latency time.Duration) {
	s.shards[0].RecordStreamOpened(latency)
}

func (s *ShardedCollector) RecordMessageSent() {
	s.shards[0].RecordMessageSent()
}

func (s *ShardedCollector) RecordMessageReceived() {
	s.shards[0].RecordMessageReceived()
}

func (s *ShardedCollector) RecordMessageLatency(latency time.Duration) {
	s.shards[0].RecordMessageLatency(latency)
}

func (s *ShardedCollector) RecordRawLatency(latency time.Duration) {
	s.shards[0].RecordRawLatency(latency)
}

func (s *ShardedCollector) RecordScheduleLag(lag time.Duration) {
	s.shards[0].RecordScheduleLag(lag)
}

func (s *ShardedCollector) RecordStreamClosed(duration time.Duration) {
	s.shards[0].RecordStreamClosed(duration)
}

func (s *ShardedCollector) RecordError(err error) {
	s.shards[0].RecordError(err)
}

func (s *ShardedCollector) RecordEndpointLatency(operation string, latency, rawLatency time.Duration, isErr bool) {
	s.shards[0].RecordEndpointLatency(operation, latency, rawLatency, isErr)
}
