package statemachine

import (
	"testing"
	"time"

	"github.com/baibeicha/weftloom/pkg/cluster/pb"
)

func TestJobFSM_LifecycleTransitions(t *testing.T) {
	job := NewJobContext("job-test", 100, 5*time.Second)

	if state, _ := job.GetState(); state != pb.JobState_JOB_STATE_PENDING {
		t.Fatalf("expected PENDING, got %s", state)
	}

	transitions := []pb.JobState{
		pb.JobState_JOB_STATE_VALIDATING,
		pb.JobState_JOB_STATE_ASSIGNING,
		pb.JobState_JOB_STATE_WAITING_READY,
		pb.JobState_JOB_STATE_SCHEDULED,
		pb.JobState_JOB_STATE_RUNNING,
		pb.JobState_JOB_STATE_FINISHING,
		pb.JobState_JOB_STATE_COMPLETED,
	}

	for _, next := range transitions {
		if err := job.Transition(next, ""); err != nil {
			t.Fatalf("transition to %s failed: %v", next, err)
		}
	}

	// Should not allow transition from terminal state
	if err := job.Transition(pb.JobState_JOB_STATE_RUNNING, ""); err == nil {
		t.Fatal("expected error transitioning from COMPLETED")
	}
}

func TestJobFSM_ReadinessTracking(t *testing.T) {
	job := NewJobContext("job-ready", 200, 10*time.Second)
	job.SetExpectedWorkers([]string{"w1", "w2"})

	if job.IsAllReady() {
		t.Fatal("expected not all ready")
	}

	allReady := job.MarkWorkerReady("w1", 100)
	if allReady || job.IsAllReady() {
		t.Fatal("expected not all ready after w1")
	}

	allReady = job.MarkWorkerReady("w2", 100)
	if !allReady || !job.IsAllReady() {
		t.Fatal("expected all ready after w2")
	}

	// Test completion tracking
	if job.MarkWorkerFinished("w1") {
		t.Fatal("expected not all finished after w1")
	}
	if !job.MarkWorkerFinished("w2") {
		t.Fatal("expected all finished after w2")
	}
}
