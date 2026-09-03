package statemachine

import (
	"sync"
	"time"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
)

// JobContext holds the in-flight state of a cluster job.
type JobContext struct {
	mu           sync.RWMutex
	JobID        string
	State        pb.JobState
	Epoch        int64
	ErrorMessage string

	RequestedRPS int64
	EffectiveRPS int64
	Duration     time.Duration
	StartTime    time.Time
	EndTime      time.Time

	ExpectedWorkers map[string]bool
	ReadyWorkers    map[string]bool
	FinishedWorkers map[string]bool
	WorkerErrors    map[string]string
	WorkerStates    map[string]*pb.WorkerJobStatus
}

// NewJobContext initializes a job state machine in PENDING state.
func NewJobContext(jobID string, requestedRPS int64, duration time.Duration) *JobContext {
	return &JobContext{
		JobID:           jobID,
		State:           pb.JobState_JOB_STATE_PENDING,
		Epoch:           1,
		RequestedRPS:    requestedRPS,
		Duration:        duration,
		ExpectedWorkers: make(map[string]bool),
		ReadyWorkers:    make(map[string]bool),
		FinishedWorkers: make(map[string]bool),
		WorkerErrors:    make(map[string]string),
		WorkerStates:    make(map[string]*pb.WorkerJobStatus),
	}
}

// Transition moves the job to a new state if the transition is allowed.
func (j *JobContext) Transition(next pb.JobState, errMsg string) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	// Terminal states cannot transition
	if j.isTerminalState(j.State) {
		return errors.NewClusterError(
			"cannot transition from terminal state "+j.State.String(),
			nil,
		)
	}

	// Always allow transitions to FAILED or CANCELLED
	if next == pb.JobState_JOB_STATE_FAILED || next == pb.JobState_JOB_STATE_CANCELLED {
		j.State = next
		if errMsg != "" {
			j.ErrorMessage = errMsg
		}
		j.EndTime = time.Now()
		return nil
	}

	valid := false
	switch j.State {
	case pb.JobState_JOB_STATE_PENDING:
		valid = (next == pb.JobState_JOB_STATE_VALIDATING)
	case pb.JobState_JOB_STATE_VALIDATING:
		valid = (next == pb.JobState_JOB_STATE_ASSIGNING)
	case pb.JobState_JOB_STATE_ASSIGNING:
		valid = (next == pb.JobState_JOB_STATE_WAITING_READY)
	case pb.JobState_JOB_STATE_WAITING_READY:
		valid = (next == pb.JobState_JOB_STATE_SCHEDULED || next == pb.JobState_JOB_STATE_ASSIGNING)
	case pb.JobState_JOB_STATE_SCHEDULED:
		valid = (next == pb.JobState_JOB_STATE_RUNNING)
	case pb.JobState_JOB_STATE_RUNNING:
		valid = (next == pb.JobState_JOB_STATE_FINISHING || next == pb.JobState_JOB_STATE_COMPLETED || next == pb.JobState_JOB_STATE_ASSIGNING)
	case pb.JobState_JOB_STATE_FINISHING:
		valid = (next == pb.JobState_JOB_STATE_COMPLETED)
	}

	if !valid {
		return errors.NewClusterError(
			"invalid job state transition from "+j.State.String()+" to "+next.String(),
			nil,
		)
	}

	j.State = next
	if errMsg != "" {
		j.ErrorMessage = errMsg
	}
	if next == pb.JobState_JOB_STATE_RUNNING && j.StartTime.IsZero() {
		j.StartTime = time.Now()
	}
	if next == pb.JobState_JOB_STATE_COMPLETED && j.EndTime.IsZero() {
		j.EndTime = time.Now()
	}
	return nil
}

func (j *JobContext) isTerminalState(s pb.JobState) bool {
	return s == pb.JobState_JOB_STATE_COMPLETED ||
		s == pb.JobState_JOB_STATE_FAILED ||
		s == pb.JobState_JOB_STATE_CANCELLED
}

// IncrementEpoch increases the epoch number for assignment invalidation.
func (j *JobContext) IncrementEpoch() int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.Epoch++
	return j.Epoch
}

// GetEpoch returns the current epoch.
func (j *JobContext) GetEpoch() int64 {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.Epoch
}

// GetState returns the current state and error message.
func (j *JobContext) GetState() (pb.JobState, string) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.State, j.ErrorMessage
}

// SetExpectedWorkers registers the list of assigned workers for readiness tracking.
func (j *JobContext) SetExpectedWorkers(workerIDs []string) {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.ExpectedWorkers = make(map[string]bool)
	j.ReadyWorkers = make(map[string]bool)
	j.FinishedWorkers = make(map[string]bool)
	for _, id := range workerIDs {
		j.ExpectedWorkers[id] = true
	}
}

// MarkWorkerReady marks a worker as ready. Returns true if all expected workers are ready.
func (j *JobContext) MarkWorkerReady(workerID string, effectiveRPS int64) bool {
	j.mu.Lock()
	defer j.mu.Unlock()

	if !j.ExpectedWorkers[workerID] {
		return false
	}
	j.ReadyWorkers[workerID] = true

	ws, exists := j.WorkerStates[workerID]
	if !exists {
		ws = &pb.WorkerJobStatus{WorkerId: workerID}
		j.WorkerStates[workerID] = ws
	}
	ws.State = "READY"
	ws.EffectiveRps = effectiveRPS

	return len(j.ReadyWorkers) == len(j.ExpectedWorkers)
}

// MarkWorkerFailed records a worker preparation or runtime failure.
func (j *JobContext) MarkWorkerFailed(workerID string, err string) {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.WorkerErrors[workerID] = err
	ws, exists := j.WorkerStates[workerID]
	if !exists {
		ws = &pb.WorkerJobStatus{WorkerId: workerID}
		j.WorkerStates[workerID] = ws
	}
	ws.State = "FAILED"
	ws.ErrorMessage = err
}

// MarkWorkerFinished records completion of a worker's workload.
func (j *JobContext) MarkWorkerFinished(workerID string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()

	if !j.ExpectedWorkers[workerID] {
		return false
	}
	j.FinishedWorkers[workerID] = true

	ws, exists := j.WorkerStates[workerID]
	if !exists {
		ws = &pb.WorkerJobStatus{WorkerId: workerID}
		j.WorkerStates[workerID] = ws
	}
	ws.State = "FINISHED"

	return len(j.FinishedWorkers) == len(j.ExpectedWorkers)
}

// IsAllReady returns true if all expected workers have reported ready.
func (j *JobContext) IsAllReady() bool {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return len(j.ExpectedWorkers) > 0 && len(j.ReadyWorkers) == len(j.ExpectedWorkers)
}

// IsAllFinished returns true if all expected workers have reported finished.
func (j *JobContext) IsAllFinished() bool {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return len(j.ExpectedWorkers) > 0 && len(j.FinishedWorkers) == len(j.ExpectedWorkers)
}

// SnapshotWorkerStates returns an immutable copy of per-worker statuses.
func (j *JobContext) SnapshotWorkerStates() map[string]*pb.WorkerJobStatus {
	j.mu.RLock()
	defer j.mu.RUnlock()

	res := make(map[string]*pb.WorkerJobStatus)
	for k, v := range j.WorkerStates {
		res[k] = &pb.WorkerJobStatus{
			WorkerId:         v.WorkerId,
			State:            v.State,
			AssignedRps:      v.AssignedRps,
			EffectiveRps:     v.EffectiveRps,
			CurrentRps:       v.CurrentRps,
			MessagesSent:     v.MessagesSent,
			MessagesReceived: v.MessagesReceived,
			ErrorsCount:      v.ErrorsCount,
			ErrorMessage:     v.ErrorMessage,
		}
	}
	return res
}
