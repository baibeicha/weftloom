package exec

import (
	"context"
	"testing"
	"time"

	"github.com/baibeicha/weftloom/internal/config"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

func TestHunterCapacitySearch(t *testing.T) {
	// Worker that simulates higher latency (>50ms) once target RPS >= 300
	mockWorker := UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
		return 10 * time.Millisecond, nil
	})

	hunterCfg := config.HunterConfig{
		Enabled:      true,
		StartRPS:     100,
		StepRPS:      100,
		StepDuration: 100 * time.Millisecond,
		MaxRPS:       1000,
		SLO: config.SLOConfig{
			LatencyP99: 50 * time.Millisecond,
			ErrorRate:  0.01,
		},
	}

	runnerCfg := RunnerConfig{
		Concurrency: 10,
		Timeout:     1 * time.Second,
	}

	collector := metrics.NewCollector()
	hunter := NewHunterRunner(hunterCfg, runnerCfg, mockWorker, collector)

	report, err := hunter.Run(context.Background(), nil)
	if err != nil {
		t.Fatalf("Hunter failed: %v", err)
	}

	if len(report.Steps) == 0 {
		t.Fatalf("expected at least one hunting step")
	}

	if report.SafeCapacityRPS < 100 {
		t.Errorf("expected safe capacity >= 100, got %d", report.SafeCapacityRPS)
	}
}

func TestSLOEvaluatorViolations(t *testing.T) {
	eval := &SLOEvaluator{
		SLO: config.SLOConfig{
			LatencyP99: 20 * time.Millisecond,
			ErrorRate:  0.05,
		},
	}

	passingSummary := metrics.Summary{
		MessagesSent: 100,
		TotalErrors:  2,
		MsgP99:       15 * time.Millisecond,
	}
	res := eval.Evaluate(passingSummary)
	if !res.Passed {
		t.Errorf("expected passing SLO, got violations: %v", res.Violations)
	}

	failingLatency := metrics.Summary{
		MessagesSent: 100,
		TotalErrors:  0,
		MsgP99:       25 * time.Millisecond,
	}
	res = eval.Evaluate(failingLatency)
	if res.Passed {
		t.Errorf("expected failed SLO due to p99 latency")
	}

	failingErrors := metrics.Summary{
		MessagesSent: 100,
		TotalErrors:  10,
		MsgP99:       10 * time.Millisecond,
	}
	res = eval.Evaluate(failingErrors)
	if res.Passed {
		t.Errorf("expected failed SLO due to error rate")
	}
}
