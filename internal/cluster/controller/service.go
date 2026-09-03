package controller

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/google/uuid"

	"github.com/baibeicha/weftloom/internal/cluster/allocator"
	"github.com/baibeicha/weftloom/internal/cluster/specbundle"
	"github.com/baibeicha/weftloom/internal/config"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

// SubmitJob accepts a load test job, computes allocation, and initiates the synchronized start sequence.
func (c *Controller) SubmitJob(ctx context.Context, req *pb.SubmitJobRequest) (*pb.JobStatusResponse, error) {
	if req == nil || req.JobConfigYaml == "" {
		return nil, errors.NewConfigError("SubmitJob requires non-empty job_config_yaml", nil)
	}

	var fileCfg config.FileConfig
	if err := yaml.Unmarshal([]byte(req.JobConfigYaml), &fileCfg); err != nil {
		return nil, errors.NewConfigError("failed to parse job_config_yaml", err)
	}

	// Validate spec bundle if present
	if req.SpecBundle != nil && len(req.SpecBundle.Files) > 0 {
		if err := specbundle.Validate(req.SpecBundle); err != nil {
			return nil, err
		}
	}

	jobID := uuid.NewString()
	targetRPS := int64(fileCfg.RPS)
	if targetRPS <= 0 {
		targetRPS = 100
	}
	concurrency := fileCfg.Concurrency
	if concurrency <= 0 {
		concurrency = 50
	}
	duration := fileCfg.Duration
	if duration <= 0 {
		duration = 10 * time.Second
	}

	allocAlgo := req.AllocatorAlgorithm
	if allocAlgo == "" {
		allocAlgo = protocol.AllocEqual
	}
	capMode := req.CapacityMode
	if capMode == "" {
		capMode = protocol.CapStrict
	}

	// Collect active workers
	activeWorkers := c.registry.ListActive()
	if len(activeWorkers) == 0 {
		return nil, errors.NewClusterError("no active workers available in cluster", nil)
	}

	var specHash string
	if req.SpecBundle != nil {
		specHash = req.SpecBundle.SpecHash
	}

	// 1. Calculate Allocation
	allocRes, err := c.alloc.Allocate(allocator.Request{
		JobID:          jobID,
		Epoch:          1,
		TargetRPS:      targetRPS,
		Concurrency:    concurrency,
		DurationMs:     duration.Milliseconds(),
		BaseSeed:       fileCfg.Seed,
		SpecHash:       specHash,
		SpecBundle:     req.SpecBundle,
		JobConfigYAML:  req.JobConfigYaml,
		Algorithm:      allocAlgo,
		CapacityMode:   capMode,
		TargetLabels:   req.TargetLabels,
		AllowLocalNode: c.cfg.AllowLocalWorker,
	}, activeWorkers)
	if err != nil {
		return nil, err
	}

	// 2. Initialize ActiveJob and FSM
	activeJob := newActiveJob(jobID, targetRPS, duration, 1, allocRes.DeficitRPS, capMode)
	activeJob.Assignments = allocRes.Assignments
	workerIDs := make([]string, 0, len(allocRes.Assignments))
	for wID := range allocRes.Assignments {
		workerIDs = append(workerIDs, wID)
	}
	activeJob.FSM.SetExpectedWorkers(workerIDs)
	_ = activeJob.FSM.Transition(pb.JobState_JOB_STATE_VALIDATING, "")
	_ = activeJob.FSM.Transition(pb.JobState_JOB_STATE_ASSIGNING, "")
	_ = activeJob.FSM.Transition(pb.JobState_JOB_STATE_WAITING_READY, "")

	c.mu.Lock()
	c.jobs[jobID] = activeJob
	c.mu.Unlock()

	// 3. Send PrepareAssignment to each chosen worker
	for wID, asgn := range allocRes.Assignments {
		rw, ok := c.registry.GetLive(wID)
		if !ok {
			return nil, errors.NewClusterError(fmt.Sprintf("worker %s disconnected during assignment dispatch", wID), nil)
		}
		err := rw.Send(&pb.ControllerMessage{
			Payload: &pb.ControllerMessage_PrepareAssignment{
				PrepareAssignment: &pb.PrepareAssignment{Assignment: asgn},
			},
		})
		if err != nil {
			return nil, errors.NewTransportError(fmt.Sprintf("failed to send PrepareAssignment to worker %s", wID), err)
		}
	}

	// 4. Launch asynchronous readiness barrier & start sequence
	go c.awaitReadinessAndStart(activeJob)

	return c.buildJobStatusResponse(activeJob), nil
}

func (c *Controller) awaitReadinessAndStart(job *ActiveJob) {
	select {
	case <-job.readyChan:
		// All workers ready! Proceed to synchronized timed start.
		c.mu.RLock()
		defer c.mu.RUnlock()

		state, _ := job.FSM.GetState()
		if state != pb.JobState_JOB_STATE_WAITING_READY {
			return
		}

		_ = job.FSM.Transition(pb.JobState_JOB_STATE_SCHEDULED, "")

		// Compute synchronized start time
		startTime := time.Now().Add(c.cfg.StartDelay)
		epoch := job.FSM.GetEpoch()

		for wID := range job.Assignments {
			if rw, ok := c.registry.GetLive(wID); ok {
				_ = rw.Send(&pb.ControllerMessage{
					Payload: &pb.ControllerMessage_StartJob{
						StartJob: &pb.StartJob{
							JobId:             job.ID,
							Epoch:             epoch,
							StartTimeUnixNano: startTime.UnixNano(),
						},
					},
				})
			}
		}

		slog.Info("All workers ready, dispatched StartJob", "job_id", job.ID, "start_time", startTime)
		job.broadcastStatus(c.buildJobStatusResponse(job))

	case <-time.After(c.cfg.ReadinessTimeout):
		// Readiness timeout
		c.mu.Lock()
		defer c.mu.Unlock()

		state, _ := job.FSM.GetState()
		if state == pb.JobState_JOB_STATE_WAITING_READY {
			slog.Error("Job readiness barrier timed out waiting for workers", "job_id", job.ID)
			_ = job.FSM.Transition(pb.JobState_JOB_STATE_FAILED, "timed out waiting for worker readiness")
			c.broadcastJobStop(job, "readiness_timeout")
			job.signalDone()
			job.broadcastStatus(c.buildJobStatusResponse(job))
		}
	}
}

// StopJob terminates a running or scheduled job.
func (c *Controller) StopJob(ctx context.Context, req *pb.StopJobRequest) (*pb.StopJobResponse, error) {
	if req == nil || req.JobId == "" {
		return nil, errors.NewConfigError("StopJob requires non-empty job_id", nil)
	}

	c.mu.Lock()
	job, exists := c.jobs[req.JobId]
	c.mu.Unlock()

	if !exists {
		return nil, errors.NewClusterError(fmt.Sprintf("job %s not found", req.JobId), nil)
	}

	reason := req.Reason
	if reason == "" {
		reason = "user_requested_stop"
	}

	_ = job.FSM.Transition(pb.JobState_JOB_STATE_CANCELLED, reason)
	c.broadcastJobStop(job, reason)
	job.signalDone()
	job.broadcastStatus(c.buildJobStatusResponse(job))

	return &pb.StopJobResponse{
		JobId:   req.JobId,
		Stopped: true,
		Message: "job stopped successfully",
	}, nil
}

// GetJobStatus returns the current status and aggregated metrics of a job.
func (c *Controller) GetJobStatus(ctx context.Context, req *pb.GetJobStatusRequest) (*pb.JobStatusResponse, error) {
	if req == nil || req.JobId == "" {
		return nil, errors.NewConfigError("GetJobStatus requires job_id", nil)
	}

	c.mu.RLock()
	job, exists := c.jobs[req.JobId]
	c.mu.RUnlock()

	if !exists {
		return nil, errors.NewClusterError(fmt.Sprintf("job %s not found", req.JobId), nil)
	}

	return c.buildJobStatusResponse(job), nil
}

// WatchJob streams real-time job status and metric updates.
func (c *Controller) WatchJob(req *pb.WatchJobRequest, stream pb.ControllerService_WatchJobServer) error {
	if req == nil || req.JobId == "" {
		return errors.NewConfigError("WatchJob requires job_id", nil)
	}

	c.mu.RLock()
	job, exists := c.jobs[req.JobId]
	c.mu.RUnlock()

	if !exists {
		return errors.NewClusterError(fmt.Sprintf("job %s not found", req.JobId), nil)
	}

	ch := make(chan *pb.JobStatusResponse, 10)
	job.addWatcher(ch)
	defer job.removeWatcher(ch)

	// Send initial status
	if err := stream.Send(c.buildJobStatusResponse(job)); err != nil {
		return err
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case status, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(status); err != nil {
				return err
			}
			if isTerminal(status.State) {
				return nil
			}
		case <-ticker.C:
			currentStatus := c.buildJobStatusResponse(job)
			if err := stream.Send(currentStatus); err != nil {
				return err
			}
			if isTerminal(currentStatus.State) {
				return nil
			}
		}
	}
}

// GetClusterStatus returns current connected workers, pressure, and cluster capacities.
func (c *Controller) GetClusterStatus(ctx context.Context, req *pb.GetClusterStatusRequest) (*pb.ClusterStatusResponse, error) {
	return c.buildClusterStatusResponse(), nil
}

// WatchCluster streams real-time cluster topology and membership changes.
func (c *Controller) WatchCluster(req *pb.WatchClusterRequest, stream pb.ControllerService_WatchClusterServer) error {
	ch := make(chan *pb.ClusterStatusResponse, 10)
	c.clusterWatchersMu.Lock()
	c.clusterWatchers[ch] = struct{}{}
	c.clusterWatchersMu.Unlock()

	defer func() {
		c.clusterWatchersMu.Lock()
		delete(c.clusterWatchers, ch)
		c.clusterWatchersMu.Unlock()
	}()

	// Send initial status
	if err := stream.Send(c.buildClusterStatusResponse()); err != nil {
		return err
	}

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case status := <-ch:
			if err := stream.Send(status); err != nil {
				return err
			}
		}
	}
}

func (c *Controller) broadcastClusterStatus() {
	status := c.buildClusterStatusResponse()
	c.clusterWatchersMu.Lock()
	defer c.clusterWatchersMu.Unlock()

	for ch := range c.clusterWatchers {
		select {
		case ch <- status:
		default:
		}
	}
}

func (c *Controller) buildClusterStatusResponse() *pb.ClusterStatusResponse {
	workersList := c.registry.List()
	workersMap := make(map[string]*pb.ClusterWorkerInfo)
	var activeCount int32
	var totalCap int64

	for _, w := range workersList {
		if w.NodeInfo == nil {
			continue
		}
		wID := w.NodeInfo.WorkerId
		workersMap[wID] = &pb.ClusterWorkerInfo{
			NodeInfo:              w.NodeInfo,
			Limits:                w.Limits,
			CurrentPressure:       w.Pressure,
			State:                 w.State,
			CurrentJobId:          w.ActiveJobID,
			LastHeartbeatUnixNano: w.LastHeartbeat.UnixNano(),
		}
		if w.State != protocol.WorkerStateDead {
			activeCount++
			if w.Limits != nil {
				totalCap += w.Limits.MaxRps
			}
		}
	}

	c.mu.RLock()
	activeJobs := make([]string, 0, len(c.jobs))
	for jID, j := range c.jobs {
		s, _ := j.FSM.GetState()
		if !isTerminal(s) {
			activeJobs = append(activeJobs, jID)
		}
	}
	c.mu.RUnlock()

	return &pb.ClusterStatusResponse{
		Workers:                 workersMap,
		ActiveWorkersCount:      activeCount,
		TotalClusterRpsCapacity: totalCap,
		ActiveJobsCount:         int32(len(activeJobs)),
		ActiveJobIds:            activeJobs,
	}
}

func (c *Controller) buildJobStatusResponse(job *ActiveJob) *pb.JobStatusResponse {
	state, errMsg := job.FSM.GetState()
	epoch := job.FSM.GetEpoch()
	workerStates := job.FSM.SnapshotWorkerStates()

	elapsed := time.Since(job.FSM.StartTime)
	if job.FSM.StartTime.IsZero() {
		elapsed = 0
	}
	if !job.FSM.EndTime.IsZero() {
		elapsed = job.FSM.EndTime.Sub(job.FSM.StartTime)
	}

	var startTimeNano int64
	if !job.FSM.StartTime.IsZero() {
		startTimeNano = job.FSM.StartTime.UnixNano()
	}

	summaryRep := job.Aggregator.ToSummaryReport(job.TargetRPS, elapsed)

	return &pb.JobStatusResponse{
		JobId:              job.ID,
		State:              state,
		ErrorMessage:       errMsg,
		RequestedRps:       job.TargetRPS,
		EffectiveRps:       summaryRep.TargetRps,
		StartTimeUnixNano:  startTimeNano,
		DurationMs:         job.Duration.Milliseconds(),
		Epoch:              epoch,
		Workers:            workerStates,
		Summary:            summaryRep,
	}
}

func isTerminal(state pb.JobState) bool {
	return state == pb.JobState_JOB_STATE_COMPLETED ||
		state == pb.JobState_JOB_STATE_FAILED ||
		state == pb.JobState_JOB_STATE_CANCELLED
}

// BuildJobYAML generates a standard Weftloom YAML test definition from flags.
func BuildJobYAML(target, service, method, transport string, rps, concurrency int, duration time.Duration, seed int64, headers map[string]string) string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("target: \"%s\"\n", target))
	b.WriteString(fmt.Sprintf("service: \"%s\"\n", service))
	b.WriteString(fmt.Sprintf("method: \"%s\"\n", method))
	b.WriteString(fmt.Sprintf("type: \"%s\"\n", transport))
	b.WriteString(fmt.Sprintf("rps: %d\n", rps))
	b.WriteString(fmt.Sprintf("concurrency: %d\n", concurrency))
	b.WriteString(fmt.Sprintf("duration: %s\n", duration.String()))
	if seed != 0 {
		b.WriteString(fmt.Sprintf("seed: %d\n", seed))
	}
	if len(headers) > 0 {
		b.WriteString("headers:\n")
		for k, v := range headers {
			b.WriteString(fmt.Sprintf("  %s: \"%s\"\n", k, v))
		}
	}
	return b.String()
}
