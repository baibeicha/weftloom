package worker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"net"
	"os"
	"runtime"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/baibeicha/weftloom/internal/cluster/executor"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

// Config configures the worker daemon.
type Config struct {
	WorkerID          string
	ControllerAddr    string
	AuthToken         string
	TLSCA             string
	TLSCert           string
	TLSKey            string
	Labels            map[string]string
	Limits            *pb.WorkerLimits
	HeartbeatInterval time.Duration
	MetricsWindow     time.Duration
	MaxStartSkew      time.Duration

	// Optional custom dialer for in-memory or bufconn testing
	CustomDialer func(context.Context, string) (net.Conn, error)
}

// Worker is the distributed load execution agent.
type Worker struct {
	mu     sync.Mutex
	cfg    Config
	ctx    context.Context
	cancel context.CancelFunc

	activeJobID   string
	activeEpoch   int64
	prepared      *executor.PreparedExecution
	buffer        *MetricBuffer
	jobCancel     context.CancelFunc
	activeJobDone chan struct{}

	stream pb.ControlPlaneService_ConnectClient
	sendMu sync.Mutex
}

func (w *Worker) sendStream(msg *pb.WorkerMessage) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	if w.stream == nil {
		return errors.NewTransportError("worker stream is nil", nil)
	}
	return w.stream.Send(msg)
}

// New creates a new Worker instance.
func New(cfg Config) *Worker {
	if cfg.WorkerID == "" {
		host, _ := os.Hostname()
		cfg.WorkerID = fmt.Sprintf("worker-%s-%d", host, time.Now().UnixNano()%10000)
	}
	if cfg.ControllerAddr == "" {
		if cfg.CustomDialer != nil {
			cfg.ControllerAddr = "passthrough://bufnet"
		} else {
			cfg.ControllerAddr = "localhost:9090"
		}
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = protocol.DefaultHeartbeatInterval
	}
	if cfg.MetricsWindow <= 0 {
		cfg.MetricsWindow = protocol.DefaultMetricsWindow
	}
	if cfg.MaxStartSkew <= 0 {
		cfg.MaxStartSkew = protocol.DefaultMaxStartSkew
	}
	if cfg.Limits == nil {
		cfg.Limits = &pb.WorkerLimits{
			MaxRps:         100000,
			MaxSenders:     1024,
			MaxInflight:    4096,
			MaxConnections: 2048,
			MaxStreams:     1024,
		}
	}
	if cfg.Labels == nil {
		cfg.Labels = make(map[string]string)
	}

	return &Worker{
		cfg: cfg,
	}
}

// Start connects to the controller and maintains connection loops until ctx is cancelled.
func (w *Worker) Start(ctx context.Context) error {
	w.ctx, w.cancel = context.WithCancel(ctx)

	backoff := time.Second
	for {
		select {
		case <-w.ctx.Done():
			return nil
		default:
		}

		err := w.connectAndServe()
		if w.ctx.Done() != nil {
			select {
			case <-w.ctx.Done():
				return nil
			default:
			}
		}

		slog.Warn("Worker disconnected from controller, stopping local load and reconnecting...", "err", err, "retry_in", backoff)
		w.stopActiveJob("controller_disconnected")

		select {
		case <-w.ctx.Done():
			return nil
		case <-time.After(backoff):
			backoff *= 2
			if backoff > 10*time.Second {
				backoff = 10 * time.Second
			}
		}
	}
}

// Stop terminates the worker.
func (w *Worker) Stop() {
	if w.cancel != nil {
		w.cancel()
	}
	w.stopActiveJob("worker_stopped")
}

func (w *Worker) connectAndServe() error {
	var dialOpts []grpc.DialOption

	if w.cfg.CustomDialer != nil {
		dialOpts = append(dialOpts, grpc.WithContextDialer(w.cfg.CustomDialer))
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else if w.cfg.TLSCert != "" || w.cfg.TLSCA != "" {
		tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
		if w.cfg.TLSCA != "" {
			caCert, err := os.ReadFile(w.cfg.TLSCA)
			if err != nil {
				return errors.NewTransportError("failed to read TLS CA file", err)
			}
			caCertPool := x509.NewCertPool()
			caCertPool.AppendCertsFromPEM(caCert)
			tlsConfig.RootCAs = caCertPool
		}
		if w.cfg.TLSCert != "" && w.cfg.TLSKey != "" {
			cert, err := tls.LoadX509KeyPair(w.cfg.TLSCert, w.cfg.TLSKey)
			if err != nil {
				return errors.NewTransportError("failed to load TLS key pair", err)
			}
			tlsConfig.Certificates = []tls.Certificate{cert}
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	// Auth token interceptor
	if w.cfg.AuthToken != "" {
		dialOpts = append(dialOpts, grpc.WithUnaryInterceptor(
			func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				ctx = metadata.AppendToOutgoingContext(ctx, protocol.AuthHeader, protocol.AuthBearer+w.cfg.AuthToken)
				return invoker(ctx, method, req, reply, cc, opts...)
			},
		))
		dialOpts = append(dialOpts, grpc.WithStreamInterceptor(
			func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				ctx = metadata.AppendToOutgoingContext(ctx, protocol.AuthHeader, protocol.AuthBearer+w.cfg.AuthToken)
				return streamer(ctx, desc, cc, method, opts...)
			},
		))
	}

	conn, err := grpc.NewClient(w.cfg.ControllerAddr, dialOpts...)
	if err != nil {
		return errors.NewTransportError("failed to dial controller", err)
	}
	defer conn.Close()

	client := pb.NewControlPlaneServiceClient(conn)
	stream, err := client.Connect(w.ctx)
	if err != nil {
		return errors.NewTransportError("failed to open control plane stream", err)
	}

	w.mu.Lock()
	w.stream = stream
	w.mu.Unlock()

	// Send Hello message
	nodeInfo := &pb.NodeInfo{
		WorkerId: w.cfg.WorkerID,
		Version:  "v0.3.0",
		CpuCount: int32(runtime.NumCPU()),
		Os:       runtime.GOOS,
		Arch:     runtime.GOARCH,
		Labels:   w.cfg.Labels,
	}

	err = stream.Send(&pb.WorkerMessage{
		Payload: &pb.WorkerMessage_Hello{
			Hello: &pb.Hello{
				NodeInfo:     nodeInfo,
				Limits:       w.cfg.Limits,
				CurrentJobId: w.activeJobID,
				CurrentEpoch: w.activeEpoch,
			},
		},
	})
	if err != nil {
		return errors.NewTransportError("failed to send Hello to controller", err)
	}

	// Wait for Welcome
	resp, err := stream.Recv()
	if err != nil {
		return errors.NewTransportError("failed to receive Welcome from controller", err)
	}

	welcome := resp.GetWelcome()
	if welcome == nil {
		return errors.NewClusterError("first message from controller was not Welcome", nil)
	}
	slog.Info("Worker connected to controller", "worker_id", w.cfg.WorkerID, "controller_version", welcome.ControllerVersion)

	streamCtx, streamCancel := context.WithCancel(w.ctx)
	defer streamCancel()

	// Launch background loops
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		w.heartbeatLoop(streamCtx, stream)
	}()

	go func() {
		defer wg.Done()
		w.flusherLoop(streamCtx, stream)
	}()

	// Message reception loop
	receiveErr := w.receiveLoop(streamCtx, stream)
	streamCancel()
	wg.Wait()

	return receiveErr
}

func (w *Worker) heartbeatLoop(ctx context.Context, stream pb.ControlPlaneService_ConnectClient) {
	ticker := time.NewTicker(w.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.mu.Lock()
			activeJob := w.activeJobID
			activeEpoch := w.activeEpoch
			w.mu.Unlock()

			hb := &pb.WorkerMessage{
				Payload: &pb.WorkerMessage_Heartbeat{
					Heartbeat: &pb.Heartbeat{
						WorkerId:          w.cfg.WorkerID,
						TimestampUnixNano: time.Now().UnixNano(),
						ActiveJobId:       activeJob,
						ActiveEpoch:       activeEpoch,
					},
				},
			}
			if err := w.sendStream(hb); err != nil {
				return
			}
		}
	}
}

func (w *Worker) flusherLoop(ctx context.Context, stream pb.ControlPlaneService_ConnectClient) {
	ticker := time.NewTicker(w.cfg.MetricsWindow)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.mu.Lock()
			buf := w.buffer
			w.mu.Unlock()

			if buf != nil {
				batch := buf.Flush()
				if batch.Counters["messages_sent"] > 0 || batch.Counters["requests_failed_total"] > 0 {
					_ = w.sendStream(&pb.WorkerMessage{
						Payload: &pb.WorkerMessage_EventBatch{
							EventBatch: batch,
						},
					})
				}
			}
		}
	}
}

func (w *Worker) receiveLoop(ctx context.Context, stream pb.ControlPlaneService_ConnectClient) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}

		switch p := msg.Payload.(type) {
		case *pb.ControllerMessage_PrepareAssignment:
			w.handlePrepareAssignment(stream, p.PrepareAssignment.Assignment)
		case *pb.ControllerMessage_StartJob:
			w.handleStartJob(stream, p.StartJob)
		case *pb.ControllerMessage_StopJob:
			w.handleStopJob(stream, p.StopJob)
		case *pb.ControllerMessage_Ping:
			_ = w.sendStream(&pb.WorkerMessage{
				Payload: &pb.WorkerMessage_Ack{
					Ack: &pb.Ack{Success: true},
				},
			})
		}
	}
}

func (w *Worker) handlePrepareAssignment(stream pb.ControlPlaneService_ConnectClient, asgn *pb.Assignment) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Stop any previous assignment
	if w.prepared != nil {
		w.prepared.Cleanup()
		w.prepared = nil
	}

	prep, err := executor.Prepare(asgn, w.cfg.Limits)
	if err != nil {
		slog.Error("Worker failed to prepare assignment", "job_id", asgn.JobId, "err", err)
		_ = w.sendStream(&pb.WorkerMessage{
			Payload: &pb.WorkerMessage_AssignmentFailed{
				AssignmentFailed: &pb.AssignmentFailed{
					JobId:        asgn.JobId,
					Epoch:        asgn.Epoch,
					WorkerId:     w.cfg.WorkerID,
					ErrorMessage: err.Error(),
				},
			},
		})
		return
	}

	w.prepared = prep
	w.activeJobID = asgn.JobId
	w.activeEpoch = asgn.Epoch

	_ = w.sendStream(&pb.WorkerMessage{
		Payload: &pb.WorkerMessage_AssignmentReady{
			AssignmentReady: &pb.AssignmentReady{
				JobId:                asgn.JobId,
				Epoch:                asgn.Epoch,
				WorkerId:             w.cfg.WorkerID,
				EffectiveRps:         prep.EffectiveRPS,
				EffectiveSenders:     prep.EffectiveSenders,
				EffectiveInflight:    prep.EffectiveInflight,
				EffectiveConnections: prep.EffectiveConnections,
				EffectiveStreams:     prep.EffectiveStreams,
			},
		},
	})
	slog.Info("Worker assignment ready", "job_id", asgn.JobId, "effective_rps", prep.EffectiveRPS)
}

func (w *Worker) handleStartJob(stream pb.ControlPlaneService_ConnectClient, startMsg *pb.StartJob) {
	w.mu.Lock()
	if w.prepared == nil || w.prepared.Assignment.JobId != startMsg.JobId {
		slog.Warn("Received StartJob for non-prepared job", "job_id", startMsg.JobId)
		w.mu.Unlock()
		return
	}
	prep := w.prepared
	durationMs := prep.Assignment.DurationMs
	w.mu.Unlock()

	go func() {
		startTime := time.Unix(0, startMsg.StartTimeUnixNano)
		now := time.Now()

		// Skew checking: if start time is significantly in the past
		if now.Sub(startTime) > w.cfg.MaxStartSkew {
			slog.Error("StartJob clock skew exceeded, rejecting start", "skew", now.Sub(startTime), "max_skew", w.cfg.MaxStartSkew)
			return
		}

		// Synchronized wait until target start time
		if waitDur := time.Until(startTime); waitDur > 0 {
			time.Sleep(waitDur)
		}

		w.mu.Lock()
		// Check if cancelled while waiting
		if w.activeJobID != startMsg.JobId {
			w.mu.Unlock()
			return
		}

		jobCtx, jobCancel := context.WithCancel(w.ctx)
		w.jobCancel = jobCancel
		w.buffer = NewMetricBuffer(startMsg.JobId, w.cfg.WorkerID, startMsg.Epoch)
		w.activeJobDone = make(chan struct{})

		if err := prep.Start(jobCtx, w.buffer); err != nil {
			slog.Error("Worker failed to start execution", "job_id", startMsg.JobId, "err", err)
			w.mu.Unlock()
			return
		}
		w.mu.Unlock()

		actualStart := time.Now()
		_ = w.sendStream(&pb.WorkerMessage{
			Payload: &pb.WorkerMessage_JobStarted{
				JobStarted: &pb.JobStarted{
					JobId:                    startMsg.JobId,
					Epoch:                    startMsg.Epoch,
					WorkerId:                 w.cfg.WorkerID,
					ActualStartTimeUnixNano: actualStart.UnixNano(),
				},
			},
		})
		slog.Info("Worker started load generation", "job_id", startMsg.JobId, "start_time", actualStart)

		// Watch for job duration completion
		if durationMs > 0 {
			select {
			case <-jobCtx.Done():
			case <-time.After(time.Duration(durationMs) * time.Millisecond):
				w.mu.Lock()
				w.stopActiveJob("duration_completed")
				buf := w.buffer
				w.mu.Unlock()

				var finalBatch *pb.EventBatch
				if buf != nil {
					finalBatch = buf.Flush()
				}
				err := w.sendStream(&pb.WorkerMessage{
					Payload: &pb.WorkerMessage_JobFinished{
						JobFinished: &pb.JobFinished{
							JobId:      startMsg.JobId,
							Epoch:      startMsg.Epoch,
							WorkerId:   w.cfg.WorkerID,
							Reason:     "duration_completed",
							FinalBatch: finalBatch,
						},
					},
				})
				if err != nil {
					slog.Error("Failed to send JobFinished", "err", err)
				} else {
					slog.Info("Worker sent JobFinished", "job_id", startMsg.JobId)
				}
			}
		}
	}()
}

func (w *Worker) handleStopJob(stream pb.ControlPlaneService_ConnectClient, stopMsg *pb.StopJob) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.activeJobID != stopMsg.JobId {
		return
	}

	w.stopActiveJob(stopMsg.Reason)

	var finalBatch *pb.EventBatch
	if w.buffer != nil {
		finalBatch = w.buffer.Flush()
	}

	_ = w.sendStream(&pb.WorkerMessage{
		Payload: &pb.WorkerMessage_JobFinished{
			JobFinished: &pb.JobFinished{
				JobId:      stopMsg.JobId,
				Epoch:      stopMsg.Epoch,
				WorkerId:   w.cfg.WorkerID,
				Reason:     stopMsg.Reason,
				FinalBatch: finalBatch,
			},
		},
	})
	slog.Info("Worker stopped job execution", "job_id", stopMsg.JobId, "reason", stopMsg.Reason)
}

func (w *Worker) stopActiveJob(reason string) {
	if w.jobCancel != nil {
		w.jobCancel()
		w.jobCancel = nil
	}
	if w.prepared != nil {
		w.prepared.Stop()
		w.prepared.Cleanup()
		w.prepared = nil
	}
	w.activeJobID = ""
}
