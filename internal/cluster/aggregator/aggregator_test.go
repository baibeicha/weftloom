package aggregator

import (
	"testing"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/baibeicha/weftloom/pkg/cluster/pb"
)

func TestAggregator_SequenceAndDuplicates(t *testing.T) {
	agg := NewAggregator("job-1", 1, 0)

	batch1 := &pb.EventBatch{
		JobId:    "job-1",
		WorkerId: "w1",
		Epoch:    1,
		Sequence: 1,
		Counters: map[string]int64{"messages_sent": 10},
	}
	if err := agg.ProcessBatch(batch1); err != nil {
		t.Fatalf("ProcessBatch 1 failed: %v", err)
	}

	// Duplicate batch
	if err := agg.ProcessBatch(batch1); err != nil {
		t.Fatalf("ProcessBatch duplicate failed: %v", err)
	}
	if agg.dupBatches != 1 {
		t.Fatalf("expected 1 duplicate batch, got %d", agg.dupBatches)
	}

	// Gap batch: seq 4 (missing 2 and 3)
	batch4 := &pb.EventBatch{
		JobId:    "job-1",
		WorkerId: "w1",
		Epoch:    1,
		Sequence: 4,
		Counters: map[string]int64{"messages_sent": 30},
	}
	if err := agg.ProcessBatch(batch4); err != nil {
		t.Fatalf("ProcessBatch 4 failed: %v", err)
	}
	if agg.lostBatches != 2 {
		t.Fatalf("expected 2 lost batches, got %d", agg.lostBatches)
	}

	sum := agg.ToMetricsSummary(40, time.Second)
	if sum.MessagesSent != 40 {
		t.Fatalf("expected 40 messages sent, got %d", sum.MessagesSent)
	}
}

func TestAggregator_HistogramMerge(t *testing.T) {
	agg := NewAggregator("job-hist", 1, 0)

	h1 := hdrhistogram.New(1, 60000000, 3)
	_ = h1.RecordValue(10000) // 10ms
	_ = h1.RecordValue(20000) // 20ms

	h2 := hdrhistogram.New(1, 60000000, 3)
	_ = h2.RecordValue(30000) // 30ms
	_ = h2.RecordValue(40000) // 40ms

	b1 := &pb.EventBatch{
		JobId:      "job-hist",
		WorkerId:   "w1",
		Epoch:      1,
		Sequence:   1,
		Counters:   map[string]int64{"messages_sent": 2, "messages_received": 2},
		Histograms: map[string]*pb.HistogramData{"message": SerializeHistogram(h1)},
	}
	b2 := &pb.EventBatch{
		JobId:      "job-hist",
		WorkerId:   "w2",
		Epoch:      1,
		Sequence:   1,
		Counters:   map[string]int64{"messages_sent": 2, "messages_received": 2},
		Histograms: map[string]*pb.HistogramData{"message": SerializeHistogram(h2)},
	}

	_ = agg.ProcessBatch(b1)
	_ = agg.ProcessBatch(b2)

	sum := agg.ToMetricsSummary(4, time.Second)
	if sum.MessagesSent != 4 {
		t.Fatalf("expected 4 sent, got %d", sum.MessagesSent)
	}

	// 10ms min, 40ms max
	if sum.MsgMin < 10*time.Millisecond || sum.MsgMax > 41*time.Millisecond {
		t.Fatalf("unexpected latency range: min %v, max %v", sum.MsgMin, sum.MsgMax)
	}
}
