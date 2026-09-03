package controlplane

import (
	"context"
	"io"
	"log/slog"
	"sync"

	"github.com/google/uuid"

	"github.com/baibeicha/weftloom/internal/cluster/registry"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

// Coordinator defines the callback interface that the controller implements to receive control events.
type Coordinator interface {
	OnWorkerConnected(workerID string)
	OnWorkerDisconnected(workerID string)
	OnAssignmentReady(msg *pb.AssignmentReady)
	OnAssignmentFailed(msg *pb.AssignmentFailed)
	OnJobStarted(msg *pb.JobStarted)
	OnJobFinished(msg *pb.JobFinished)
	OnEventBatch(batch *pb.EventBatch)
}

// ControlPlaneServer implements pb.ControlPlaneServiceServer.
type ControlPlaneServer struct {
	pb.UnimplementedControlPlaneServiceServer

	mu          sync.RWMutex
	registry    *registry.WorkerRegistry
	coordinator Coordinator
	version     string
}

// NewControlPlaneServer creates a new control plane gRPC service instance.
func NewControlPlaneServer(reg *registry.WorkerRegistry, coord Coordinator, version string) *ControlPlaneServer {
	if version == "" {
		version = "v0.3.0"
	}
	return &ControlPlaneServer{
		registry:    reg,
		coordinator: coord,
		version:     version,
	}
}

// Connect handles the bi-directional gRPC streaming connection from a worker.
func (s *ControlPlaneServer) Connect(stream pb.ControlPlaneService_ConnectServer) error {
	// First message MUST be Hello
	firstMsg, err := stream.Recv()
	if err != nil {
		return errors.NewTransportError("failed to receive Hello handshake from worker", err)
	}

	hello := firstMsg.GetHello()
	if hello == nil || hello.NodeInfo == nil || hello.NodeInfo.WorkerId == "" {
		return errors.NewClusterError("first message must be a valid Hello with NodeInfo", nil)
	}

	workerID := hello.NodeInfo.WorkerId
	sessionID := uuid.NewString()

	// Register worker
	_, err = s.registry.Register(hello.NodeInfo, hello.Limits, stream)
	if err != nil {
		return err
	}
	defer func() {
		s.registry.Unregister(workerID)
		if s.coordinator != nil {
			s.coordinator.OnWorkerDisconnected(workerID)
		}
		slog.Info("Worker connection closed and unregistered", "worker_id", workerID)
	}()

	// Send Welcome
	welcomeMsg := &pb.ControllerMessage{
		Payload: &pb.ControllerMessage_Welcome{
			Welcome: &pb.Welcome{
				ControllerVersion:   s.version,
				SessionId:           sessionID,
				HeartbeatIntervalMs: protocol.DefaultHeartbeatInterval.Milliseconds(),
			},
		},
	}
	if err := stream.Send(welcomeMsg); err != nil {
		return errors.NewTransportError("failed to send Welcome to worker", err)
	}

	slog.Info("Worker connected and registered", "worker_id", workerID, "session_id", sessionID)
	if s.coordinator != nil {
		s.coordinator.OnWorkerConnected(workerID)
	}

	// Main receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			if err == io.EOF || context.Cause(stream.Context()) != nil {
				return nil
			}
			return err
		}

		switch p := msg.Payload.(type) {
		case *pb.WorkerMessage_Heartbeat:
			s.registry.UpdateHeartbeat(
				p.Heartbeat.WorkerId,
				p.Heartbeat.Pressure,
				p.Heartbeat.ActiveJobId,
				p.Heartbeat.ActiveEpoch,
			)

		case *pb.WorkerMessage_AssignmentReady:
			if s.coordinator != nil {
				s.coordinator.OnAssignmentReady(p.AssignmentReady)
			}

		case *pb.WorkerMessage_AssignmentFailed:
			if s.coordinator != nil {
				s.coordinator.OnAssignmentFailed(p.AssignmentFailed)
			}

		case *pb.WorkerMessage_JobStarted:
			if s.coordinator != nil {
				s.coordinator.OnJobStarted(p.JobStarted)
			}

		case *pb.WorkerMessage_JobFinished:
			if s.coordinator != nil {
				s.coordinator.OnJobFinished(p.JobFinished)
			}

		case *pb.WorkerMessage_EventBatch:
			if s.coordinator != nil {
				s.coordinator.OnEventBatch(p.EventBatch)
			}

		case *pb.WorkerMessage_Goodbye:
			slog.Info("Worker sent Goodbye", "worker_id", p.Goodbye.WorkerId, "reason", p.Goodbye.Reason)
			return nil

		case *pb.WorkerMessage_Ack:
			// Ack from ping
		}
	}
}
