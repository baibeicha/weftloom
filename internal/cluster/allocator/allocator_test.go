package allocator

import (
	"testing"

	"github.com/baibeicha/weftloom/internal/cluster/registry"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

func makeWorker(id string, maxRps int64, labels map[string]string) *registry.RegisteredWorker {
	return &registry.RegisteredWorker{
		NodeInfo: &pb.NodeInfo{
			WorkerId: id,
			Labels:   labels,
		},
		Limits: &pb.WorkerLimits{
			MaxRps:      maxRps,
			MaxSenders:  100,
			MaxInflight: 200,
		},
		State: protocol.WorkerStateReady,
	}
}

func TestAllocator_Equal(t *testing.T) {
	alloc := New()
	workers := []*registry.RegisteredWorker{
		makeWorker("w1", 1000, nil),
		makeWorker("w2", 1000, nil),
		makeWorker("w3", 1000, nil),
	}

	res, err := alloc.Allocate(Request{
		JobID:       "job-1",
		TargetRPS:   100,
		Concurrency: 60,
		Algorithm:   protocol.AllocEqual,
	}, workers)
	if err != nil {
		t.Fatalf("Allocate failed: %v", err)
	}

	if res.EffectiveRPS != 100 {
		t.Fatalf("expected effective RPS 100, got %d", res.EffectiveRPS)
	}
	if len(res.Assignments) != 3 {
		t.Fatalf("expected 3 assignments, got %d", len(res.Assignments))
	}

	// 100 / 3 = 33 + 33 + 34
	sum := int64(0)
	seeds := make(map[int64]bool)
	for _, asgn := range res.Assignments {
		sum += asgn.TargetRps
		if seeds[asgn.Seed] {
			t.Fatalf("duplicate seed detected: %d", asgn.Seed)
		}
		seeds[asgn.Seed] = true
	}
	if sum != 100 {
		t.Fatalf("expected sum 100, got %d", sum)
	}
}

func TestAllocator_Capacity(t *testing.T) {
	alloc := New()
	workers := []*registry.RegisteredWorker{
		makeWorker("w1", 1000, nil), // 25%
		makeWorker("w2", 3000, nil), // 75%
	}

	res, err := alloc.Allocate(Request{
		JobID:        "job-cap",
		TargetRPS:    1000,
		Algorithm:    protocol.AllocCapacity,
		CapacityMode: protocol.CapStrict,
	}, workers)
	if err != nil {
		t.Fatalf("Allocate failed: %v", err)
	}

	if res.Assignments["w1"].TargetRps != 250 {
		t.Fatalf("expected w1 to get 250, got %d", res.Assignments["w1"].TargetRps)
	}
	if res.Assignments["w2"].TargetRps != 750 {
		t.Fatalf("expected w2 to get 750, got %d", res.Assignments["w2"].TargetRps)
	}
}

func TestAllocator_Labels(t *testing.T) {
	alloc := New()
	workers := []*registry.RegisteredWorker{
		makeWorker("w1", 1000, map[string]string{"zone": "eu-central"}),
		makeWorker("w2", 1000, map[string]string{"zone": "us-east"}),
	}

	res, err := alloc.Allocate(Request{
		JobID:        "job-labels",
		TargetRPS:    500,
		Algorithm:    protocol.AllocLabels,
		TargetLabels: map[string]string{"zone": "eu-central"},
	}, workers)
	if err != nil {
		t.Fatalf("Allocate failed: %v", err)
	}

	if len(res.Assignments) != 1 {
		t.Fatalf("expected 1 assignment, got %d", len(res.Assignments))
	}
	if _, ok := res.Assignments["w1"]; !ok {
		t.Fatal("expected assignment to be given to w1")
	}
}

func TestAllocator_CapacityPolicies(t *testing.T) {
	alloc := New()
	workers := []*registry.RegisteredWorker{
		makeWorker("w1", 100, nil),
	}

	// 1. Strict should fail on deficit
	_, err := alloc.Allocate(Request{
		JobID:        "job-strict",
		TargetRPS:    200,
		CapacityMode: protocol.CapStrict,
	}, workers)
	if err == nil {
		t.Fatal("expected strict capacity mode to fail")
	}

	// 2. Best effort should scale down
	resBE, err := alloc.Allocate(Request{
		JobID:        "job-be",
		TargetRPS:    200,
		CapacityMode: protocol.CapBestEffort,
	}, workers)
	if err != nil {
		t.Fatalf("best_effort failed: %v", err)
	}
	if resBE.EffectiveRPS != 100 {
		t.Fatalf("expected effective RPS 100, got %d", resBE.EffectiveRPS)
	}
	if resBE.DeficitRPS != 100 {
		t.Fatalf("expected deficit RPS 100, got %d", resBE.DeficitRPS)
	}
}
