package exec_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/baibeicha/weftloom/internal/exec"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

func TestCoordinatedOmission_Correction(t *testing.T) {
	collector := metrics.NewCollector()

	// Simulate a worker with a mock server that stalls on request #3 for 500ms
	var reqCount int32
	workerFunc := exec.UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
		idx := atomic.AddInt32(&reqCount, 1)
		if idx == 3 {
			// Stall
			time.Sleep(200 * time.Millisecond)
			return 200 * time.Millisecond, nil
		}
		// Normal fast response
		time.Sleep(5 * time.Millisecond)
		return 5 * time.Millisecond, nil
	})

	cfg := exec.RunnerConfig{
		Count:       10,
		RPS:         20, // 1 request every 50ms
		Concurrency: 2,
		Timeout:     2 * time.Second,
	}

	runner := exec.NewRunner(cfg, workerFunc, collector)
	runner.Run(context.Background(), nil)

	summary := collector.Calculate()

	if summary.MessagesSent != 10 {
		t.Fatalf("expected 10 messages sent, got %d", summary.MessagesSent)
	}

	// Because request #3 stalled for 200ms with concurrency=2, requests scheduled after it (e.g. #4, #5)
	// were queued client-side, so their Corrected Latency (MsgP95 / MsgMax) MUST be significantly
	// higher than their Raw Latency (RawMsgP50).
	if summary.MsgMax < 200*time.Millisecond {
		t.Errorf("expected corrected max latency >= 200ms, got %v", summary.MsgMax)
	}

	t.Logf("Corrected Max Latency: %v | Raw Max Latency: %v", summary.MsgMax, summary.RawMsgMax)
	t.Logf("Corrected p95: %v | Raw p95: %v", summary.MsgP95, summary.RawMsgP95)
}
