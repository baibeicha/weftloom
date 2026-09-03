package exec

import (
	"context"
	"testing"
	"time"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

func TestRunnerConstantRate(t *testing.T) {
	collector := metrics.NewCollector()
	var requestCount int

	worker := UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
		requestCount++
		time.Sleep(1 * time.Millisecond)
		return 1 * time.Millisecond, nil
	})

	cfg := RunnerConfig{
		Count:       10,
		RPS:         100,
		Concurrency: 5,
		Timeout:     time.Second,
	}

	runner := NewRunner(cfg, worker, collector)
	runner.Run(context.Background(), nil)

	sum := collector.Calculate()
	if sum.MessagesSent != 10 {
		t.Fatalf("Expected 10 messages sent, got %d", sum.MessagesSent)
	}
	if sum.MessagesReceived != 10 {
		t.Fatalf("Expected 10 messages received, got %d", sum.MessagesReceived)
	}
	if sum.TotalErrors != 0 {
		t.Fatalf("Expected 0 errors, got %d", sum.TotalErrors)
	}
}

func TestLoadProfileRamp(t *testing.T) {
	profile := NewRampProfile(10, 100, 10*time.Second)

	rps0 := profile.GetTargetRPS(0)
	if rps0 != 10 {
		t.Errorf("Expected 10 RPS at t=0, got %d", rps0)
	}

	rpsHalf := profile.GetTargetRPS(5 * time.Second)
	if rpsHalf != 55 {
		t.Errorf("Expected 55 RPS at t=5s, got %d", rpsHalf)
	}

	rpsEnd := profile.GetTargetRPS(10 * time.Second)
	if rpsEnd != 100 {
		t.Errorf("Expected 100 RPS at t=10s, got %d", rpsEnd)
	}
}
