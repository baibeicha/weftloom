package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	"github.com/baibeicha/weftloom/internal/cluster/aggregator"
	"github.com/baibeicha/weftloom/internal/cluster/allocator"
	"github.com/baibeicha/weftloom/internal/cluster/controlplane"
	"github.com/baibeicha/weftloom/internal/cluster/registry"
	"github.com/baibeicha/weftloom/internal/cluster/statemachine"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

// ActiveJob tracks runtime state, FSM, and metrics aggregation for an active job.
type ActiveJob struct {
	mu           sync.RWMutex
	ID           string
	FSM          *statemachine.JobContext
	Aggregator   *aggregator.Aggregator
	Assignments  map[string]*pb.Assignment
	CapacityMode string
	TargetRPS    int64
	Duration     time.Duration

	readyChan chan struct{}
	readyOnce sync.Once
	doneChan  chan struct{}
	doneOnce  sync.Once

	watchers   map[chan *pb.JobStatusResponse]struct{}
	watchersMu sync.Mutex
}

func newActiveJob(id string, requestedRPS int64, duration time.Duration, epoch int64, deficitRPS int64, capMode string) *ActiveJob {
	return &ActiveJob{
		ID:           id,
		FSM:          statemachine.NewJobContext(id, requestedRPS, duration),
		Aggregator:   aggregator.NewAggregator(id, epoch, deficitRPS),
		Assignments:  make(map[string]*pb.Assignment),
		CapacityMode: capMode,
		TargetRPS:    requestedRPS,
		Duration:     duration,
		readyChan:    make(chan struct{}),
		doneChan:     make(chan struct{}),
		watchers:     make(map[chan *pb.JobStatusResponse]struct{}),
	}
}

func (j *ActiveJob) signalReady() {
	j.readyOnce.Do(func() {
		close(j.readyChan)
	})
}

func (j *ActiveJob) signalDone() {
	j.doneOnce.Do(func() {
		close(j.doneChan)
	})
}

func (j *ActiveJob) addWatcher(ch chan *pb.JobStatusResponse) {
	j.watchersMu.Lock()
	defer j.watchersMu.Unlock()
	j.watchers[ch] = struct{}{}
}

func (j *ActiveJob) removeWatcher(ch chan *pb.JobStatusResponse) {
	j.watchersMu.Lock()
	defer j.watchersMu.Unlock()
	delete(j.watchers, ch)
}

func (j *ActiveJob) broadcastStatus(status *pb.JobStatusResponse) {
	j.watchersMu.Lock()
	defer j.watchersMu.Unlock()
	for ch := range j.watchers {
		select {
		case ch <- status:
		default:
		}
	}
}

// Config configures the controller server.
type Config struct {
	ListenAddr        string
	AuthToken         string
	TLSCA             string
	TLSCert           string
	TLSKey            string
	HeartbeatTimeout  time.Duration
	ReadinessTimeout  time.Duration
	StartDelay        time.Duration
	AllowLocalWorker  bool
	LocalWorkerLimits *pb.WorkerLimits
	Version           string

	// Optional custom listener for in-memory / bufconn testing
	CustomListener net.Listener
}

// Controller is the central coordinator of the Weftloom cluster.
type Controller struct {
	pb.UnimplementedControllerServiceServer

	mu       sync.RWMutex
	cfg      Config
	registry *registry.WorkerRegistry
	alloc    *allocator.Allocator

	jobs map[string]*ActiveJob

	grpcServer *grpc.Server
	listener   net.Listener

	clusterWatchers   map[chan *pb.ClusterStatusResponse]struct{}
	clusterWatchersMu sync.Mutex

	ctx    context.Context
	cancel context.CancelFunc
}

// New creates a new Controller instance.
func New(cfg Config) *Controller {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":9090"
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = protocol.DefaultHeartbeatTimeout
	}
	if cfg.ReadinessTimeout <= 0 {
		cfg.ReadinessTimeout = protocol.DefaultReadinessTimeout
	}
	if cfg.StartDelay <= 0 {
		cfg.StartDelay = protocol.DefaultStartDelay
	}
	if cfg.Version == "" {
		cfg.Version = "v0.3.0"
	}

	c := &Controller{
		cfg:             cfg,
		registry:        registry.NewWorkerRegistry(),
		alloc:           allocator.New(),
		jobs:            make(map[string]*ActiveJob),
		clusterWatchers: make(map[chan *pb.ClusterStatusResponse]struct{}),
	}
	return c
}

// Start launches the gRPC server and background supervisor loops.
func (c *Controller) Start(ctx context.Context) error {
	c.ctx, c.cancel = context.WithCancel(ctx)

	var serverOpts []grpc.ServerOption

	// TLS Setup
	if c.cfg.TLSCert != "" && c.cfg.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(c.cfg.TLSCert, c.cfg.TLSKey)
		if err != nil {
			return errors.NewTransportError("failed to load TLS server certificates", err)
		}
		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		}
		if c.cfg.TLSCA != "" {
			caCert, err := os.ReadFile(c.cfg.TLSCA)
			if err != nil {
				return errors.NewTransportError("failed to read TLS CA certificate", err)
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(caCert)
			tlsConfig.ClientCAs = pool
			tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		}
		serverOpts = append(serverOpts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}

	// Auth token interceptor
	if c.cfg.AuthToken != "" {
		authUnary := func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
			if err := c.verifyAuth(ctx); err != nil {
				return nil, err
			}
			return handler(ctx, req)
		}
		authStream := func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := c.verifyAuth(ss.Context()); err != nil {
				return err
			}
			return handler(srv, ss)
		}
		serverOpts = append(serverOpts, grpc.UnaryInterceptor(authUnary), grpc.StreamInterceptor(authStream))
	}

	c.grpcServer = grpc.NewServer(serverOpts...)

	// Register services
	cpServer := controlplane.NewControlPlaneServer(c.registry, c, c.cfg.Version)
	pb.RegisterControlPlaneServiceServer(c.grpcServer, cpServer)
	pb.RegisterControllerServiceServer(c.grpcServer, c)

	var lis net.Listener
	if c.cfg.CustomListener != nil {
		lis = c.cfg.CustomListener
	} else {
		var err error
		lis, err = net.Listen("tcp", c.cfg.ListenAddr)
		if err != nil {
			return errors.NewTransportError("failed to bind controller listener", err)
		}
	}
	c.listener = lis

	// Launch supervisor goroutines
	go c.heartbeatMonitorLoop()

	slog.Info("Controller listening", "addr", lis.Addr().String(), "tls", c.cfg.TLSCert != "")

	// Serve in background
	go func() {
		if err := c.grpcServer.Serve(lis); err != nil && err != grpc.ErrServerStopped {
			slog.Error("gRPC server error", "err", err)
		}
	}()

	return nil
}

// Stop terminates the controller cleanly.
func (c *Controller) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
	if c.grpcServer != nil {
		c.grpcServer.Stop()
	}
	if c.listener != nil {
		_ = c.listener.Close()
	}
}

func (c *Controller) verifyAuth(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return errors.NewTransportError("unauthenticated: missing metadata", nil)
	}
	vals := md.Get(protocol.AuthHeader)
	expected := protocol.AuthBearer + c.cfg.AuthToken
	for _, v := range vals {
		if v == expected || v == c.cfg.AuthToken {
			return nil
		}
	}
	return errors.NewTransportError("unauthenticated: invalid auth token", nil)
}

func (c *Controller) heartbeatMonitorLoop() {
	ticker := time.NewTicker(c.cfg.HeartbeatTimeout / 2)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.registry.CheckHeartbeats(c.cfg.HeartbeatTimeout, func(w *registry.RegisteredWorker) {
				slog.Warn("Heartbeat timeout for worker", "worker_id", w.NodeInfo.WorkerId)
				c.handleWorkerLost(w.NodeInfo.WorkerId)
			})
		}
	}
}

func (c *Controller) handleWorkerLost(workerID string) {
	c.mu.Lock()
	for _, job := range c.jobs {
		state, _ := job.FSM.GetState()
		if state == pb.JobState_JOB_STATE_RUNNING || state == pb.JobState_JOB_STATE_WAITING_READY || state == pb.JobState_JOB_STATE_SCHEDULED {
			if _, assigned := job.Assignments[workerID]; assigned {
				if job.CapacityMode == protocol.CapStrict {
					slog.Error("Worker lost under strict capacity mode, aborting job", "worker_id", workerID, "job_id", job.ID)
					_ = job.FSM.Transition(pb.JobState_JOB_STATE_FAILED, fmt.Sprintf("assigned worker %s disconnected under strict capacity mode", workerID))
					c.broadcastJobStop(job, "worker_lost")
					job.signalDone()
				} else {
					slog.Warn("Worker lost under best_effort mode, re-evaluating allocation", "worker_id", workerID, "job_id", job.ID)
					// Increment epoch to invalidate dead worker's assignment
					newEpoch := job.FSM.IncrementEpoch()
					delete(job.Assignments, workerID)
					c.rebalanceJobLocked(job, newEpoch)
				}
			}
		}
	}
	c.mu.Unlock()

	c.broadcastClusterStatus()
}

func (c *Controller) rebalanceJobLocked(job *ActiveJob, newEpoch int64) {
	activeWorkers := c.registry.ListActive()
	allocRes, err := c.alloc.Allocate(allocator.Request{
		JobID:          job.ID,
		Epoch:          newEpoch,
		TargetRPS:      job.TargetRPS,
		Concurrency:    len(activeWorkers) * 50,
		DurationMs:     job.Duration.Milliseconds(),
		Algorithm:      protocol.AllocEqual,
		CapacityMode:   job.CapacityMode,
		AllowLocalNode: c.cfg.AllowLocalWorker,
	}, activeWorkers)
	if err != nil {
		_ = job.FSM.Transition(pb.JobState_JOB_STATE_FAILED, "failed to rebalance after worker loss: "+err.Error())
		c.broadcastJobStop(job, "rebalance_failed")
		job.signalDone()
		return
	}

	job.Assignments = allocRes.Assignments
	for wID, asgn := range allocRes.Assignments {
		if rw, ok := c.registry.GetLive(wID); ok {
			_ = rw.Send(&pb.ControllerMessage{
				Payload: &pb.ControllerMessage_UpdateAssignment{
					UpdateAssignment: &pb.UpdateAssignment{Assignment: asgn},
				},
			})
		}
	}
}

func (c *Controller) broadcastJobStop(job *ActiveJob, reason string) {
	for wID, asgn := range job.Assignments {
		if rw, ok := c.registry.GetLive(wID); ok {
			_ = rw.Send(&pb.ControllerMessage{
				Payload: &pb.ControllerMessage_StopJob{
					StopJob: &pb.StopJob{
						JobId:  job.ID,
						Epoch:  asgn.Epoch,
						Reason: reason,
						Force:  true,
					},
				},
			})
		}
	}
}

// Coordinator Callbacks

func (c *Controller) OnWorkerConnected(workerID string) {
	c.broadcastClusterStatus()
}

func (c *Controller) OnWorkerDisconnected(workerID string) {
	c.handleWorkerLost(workerID)
}

func (c *Controller) OnAssignmentReady(msg *pb.AssignmentReady) {
	c.mu.RLock()
	job, exists := c.jobs[msg.JobId]
	c.mu.RUnlock()

	if !exists {
		return
	}

	allReady := job.FSM.MarkWorkerReady(msg.WorkerId, msg.EffectiveRps)
	if allReady {
		job.signalReady()
	}
}

func (c *Controller) OnAssignmentFailed(msg *pb.AssignmentFailed) {
	c.mu.RLock()
	job, exists := c.jobs[msg.JobId]
	c.mu.RUnlock()

	if !exists {
		return
	}

	job.FSM.MarkWorkerFailed(msg.WorkerId, msg.ErrorMessage)
	_ = job.FSM.Transition(pb.JobState_JOB_STATE_FAILED, fmt.Sprintf("worker %s failed assignment: %s", msg.WorkerId, msg.ErrorMessage))
	c.broadcastJobStop(job, "assignment_failed")
	job.signalDone()
}

func (c *Controller) OnJobStarted(msg *pb.JobStarted) {
	c.mu.RLock()
	job, exists := c.jobs[msg.JobId]
	c.mu.RUnlock()

	if exists {
		_ = job.FSM.Transition(pb.JobState_JOB_STATE_RUNNING, "")
	}
}

func (c *Controller) OnJobFinished(msg *pb.JobFinished) {
	slog.Info("Controller OnJobFinished called", "worker_id", msg.WorkerId, "job_id", msg.JobId)
	c.mu.RLock()
	job, exists := c.jobs[msg.JobId]
	c.mu.RUnlock()

	if !exists {
		slog.Warn("Controller OnJobFinished job not found", "job_id", msg.JobId)
		return
	}

	if msg.FinalBatch != nil {
		_ = job.Aggregator.ProcessBatch(msg.FinalBatch)
	}

	allFinished := job.FSM.MarkWorkerFinished(msg.WorkerId)
	slog.Info("Controller MarkWorkerFinished", "worker_id", msg.WorkerId, "all_finished", allFinished)
	if allFinished {
		if err := job.FSM.Transition(pb.JobState_JOB_STATE_COMPLETED, ""); err != nil {
			slog.Error("Controller Transition to COMPLETED failed", "err", err)
		}
		job.signalDone()
		job.broadcastStatus(c.buildJobStatusResponse(job))
	}
}

func (c *Controller) OnEventBatch(batch *pb.EventBatch) {
	c.mu.RLock()
	job, exists := c.jobs[batch.JobId]
	c.mu.RUnlock()

	if !exists {
		return
	}

	_ = job.Aggregator.ProcessBatch(batch)
	job.broadcastStatus(c.buildJobStatusResponse(job))
}
