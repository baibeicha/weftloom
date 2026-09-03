package executor

import (
	"context"
	"testing"
	"time"

	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

func TestExecutor_PrepareAndRunMock(t *testing.T) {
	asgn := &pb.Assignment{
		JobId:        "job-exec-test",
		TargetRps:    50,
		MaxSenders:   5,
		MaxInflight:  10,
		DurationMs:   100,
	}

	localLimits := &pb.WorkerLimits{
		MaxRps: 20, // Should constrain assigned 50 to 20
	}

	prep, err := Prepare(asgn, localLimits)
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	defer prep.Cleanup()

	if prep.EffectiveRPS != 20 {
		t.Fatalf("expected effective RPS 20, got %d", prep.EffectiveRPS)
	}

	coll := metrics.NewCollector()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	if err := prep.Start(ctx, coll); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Wait for runner execution
	time.Sleep(150 * time.Millisecond)
	prep.Stop()

	sum := coll.Calculate()
	if sum.MessagesSent == 0 {
		t.Fatal("expected messages to be sent during mock execution")
	}
}
