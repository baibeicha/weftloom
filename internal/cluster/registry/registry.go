package registry

import (
	"sync"
	"time"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

// WorkerControlStream represents the outbound sending half of a worker's gRPC stream.
type WorkerControlStream interface {
	Send(*pb.ControllerMessage) error
}

// RegisteredWorker holds information and active session state for a worker node.
type RegisteredWorker struct {
	mu            sync.RWMutex
	NodeInfo      *pb.NodeInfo
	Limits        *pb.WorkerLimits
	Pressure      *pb.WorkerPressure
	State         string // READY, BUSY, DEAD
	ActiveJobID   string
	ActiveEpoch   int64
	LastHeartbeat time.Time
	Stream        WorkerControlStream
	sendMu        sync.Mutex
}

// Send sends a ControllerMessage to the worker safely across concurrent goroutines.
func (w *RegisteredWorker) Send(msg *pb.ControllerMessage) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	if w.Stream == nil {
		return errors.NewTransportError("worker stream is nil", nil)
	}
	return w.Stream.Send(msg)
}

// CloneSnapshot returns an immutable copy of the worker information.
func (w *RegisteredWorker) CloneSnapshot() *RegisteredWorker {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.cloneSnapshotLocked()
}

func (w *RegisteredWorker) cloneSnapshotLocked() *RegisteredWorker {
	labels := make(map[string]string)
	if w.NodeInfo != nil && w.NodeInfo.Labels != nil {
		for k, v := range w.NodeInfo.Labels {
			labels[k] = v
		}
	}

	var nodeInfo *pb.NodeInfo
	if w.NodeInfo != nil {
		nodeInfo = &pb.NodeInfo{
			WorkerId:    w.NodeInfo.WorkerId,
			Version:     w.NodeInfo.Version,
			Addr:        w.NodeInfo.Addr,
			CpuCount:    w.NodeInfo.CpuCount,
			MemoryBytes: w.NodeInfo.MemoryBytes,
			Os:          w.NodeInfo.Os,
			Arch:        w.NodeInfo.Arch,
			Labels:      labels,
		}
	}

	var limits *pb.WorkerLimits
	if w.Limits != nil {
		limits = &pb.WorkerLimits{
			MaxRps:         w.Limits.MaxRps,
			MaxSenders:     w.Limits.MaxSenders,
			MaxInflight:    w.Limits.MaxInflight,
			MaxConnections: w.Limits.MaxConnections,
			MaxStreams:     w.Limits.MaxStreams,
			CpuBudget:      w.Limits.CpuBudget,
		}
	}

	var pressure *pb.WorkerPressure
	if w.Pressure != nil {
		pressure = &pb.WorkerPressure{
			WorkerId:         w.Pressure.WorkerId,
			SenderQueueDepth: w.Pressure.SenderQueueDepth,
			ScheduleLagMs:    w.Pressure.ScheduleLagMs,
			DroppedEvents:    w.Pressure.DroppedEvents,
			Saturated:        w.Pressure.Saturated,
		}
	}

	return &RegisteredWorker{
		NodeInfo:      nodeInfo,
		Limits:        limits,
		Pressure:      pressure,
		State:         w.State,
		ActiveJobID:   w.ActiveJobID,
		ActiveEpoch:   w.ActiveEpoch,
		LastHeartbeat: w.LastHeartbeat,
		Stream:        w.Stream,
	}
}

// WorkerRegistry manages the live set of workers connected to the controller.
type WorkerRegistry struct {
	mu      sync.RWMutex
	workers map[string]*RegisteredWorker
}

// NewWorkerRegistry creates an empty worker registry.
func NewWorkerRegistry() *WorkerRegistry {
	return &WorkerRegistry{
		workers: make(map[string]*RegisteredWorker),
	}
}

// Register registers or updates an incoming worker connection.
func (r *WorkerRegistry) Register(nodeInfo *pb.NodeInfo, limits *pb.WorkerLimits, stream WorkerControlStream) (*RegisteredWorker, error) {
	if nodeInfo == nil || nodeInfo.WorkerId == "" {
		return nil, errors.NewConfigError("worker registration requires a valid WorkerId", nil)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	w := &RegisteredWorker{
		NodeInfo:      nodeInfo,
		Limits:        limits,
		State:         protocol.WorkerStateReady,
		LastHeartbeat: time.Now(),
		Stream:        stream,
	}
	r.workers[nodeInfo.WorkerId] = w
	return w, nil
}

// Unregister removes or marks a worker as dead.
func (r *WorkerRegistry) Unregister(workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.workers, workerID)
}

// UpdateHeartbeat updates the last heartbeat time and latest pressure report.
func (r *WorkerRegistry) UpdateHeartbeat(workerID string, pressure *pb.WorkerPressure, activeJobID string, activeEpoch int64) {
	r.mu.RLock()
	w, exists := r.workers[workerID]
	r.mu.RUnlock()

	if !exists {
		return
	}

	w.mu.Lock()
	w.LastHeartbeat = time.Now()
	if pressure != nil {
		w.Pressure = pressure
	}
	w.ActiveJobID = activeJobID
	w.ActiveEpoch = activeEpoch
	w.mu.Unlock()
}

// SetWorkerState sets state (READY, BUSY, DEAD) and associated active job info.
func (r *WorkerRegistry) SetWorkerState(workerID string, state string, jobID string, epoch int64) {
	r.mu.RLock()
	w, exists := r.workers[workerID]
	r.mu.RUnlock()

	if !exists {
		return
	}

	w.mu.Lock()
	w.State = state
	w.ActiveJobID = jobID
	w.ActiveEpoch = epoch
	w.mu.Unlock()
}

// Get returns the snapshot of a worker by ID.
func (r *WorkerRegistry) Get(workerID string) (*RegisteredWorker, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	w, exists := r.workers[workerID]
	if !exists {
		return nil, false
	}
	return w.CloneSnapshot(), true
}

// GetLive returns the actual mutable reference for stream operations.
func (r *WorkerRegistry) GetLive(workerID string) (*RegisteredWorker, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	w, exists := r.workers[workerID]
	return w, exists
}

// List returns snapshots of all registered workers.
func (r *WorkerRegistry) List() []*RegisteredWorker {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]*RegisteredWorker, 0, len(r.workers))
	for _, w := range r.workers {
		result = append(result, w.CloneSnapshot())
	}
	return result
}

// ListActive returns snapshots of all workers currently not marked DEAD.
func (r *WorkerRegistry) ListActive() []*RegisteredWorker {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]*RegisteredWorker, 0, len(r.workers))
	for _, w := range r.workers {
		w.mu.RLock()
		isDead := w.State == protocol.WorkerStateDead
		w.mu.RUnlock()
		if !isDead {
			result = append(result, w.CloneSnapshot())
		}
	}
	return result
}

// CheckHeartbeats inspects all workers and invokes onDead if a worker exceeded timeout.
func (r *WorkerRegistry) CheckHeartbeats(timeout time.Duration, onDead func(worker *RegisteredWorker)) {
	now := time.Now()

	r.mu.RLock()
	workers := make([]*RegisteredWorker, 0, len(r.workers))
	for _, w := range r.workers {
		workers = append(workers, w)
	}
	r.mu.RUnlock()

	for _, w := range workers {
		w.mu.Lock()
		if w.State != protocol.WorkerStateDead && now.Sub(w.LastHeartbeat) > timeout {
			w.State = protocol.WorkerStateDead
			snap := w.cloneSnapshotLocked()
			w.mu.Unlock()
			if onDead != nil {
				onDead(snap)
			}
		} else {
			w.mu.Unlock()
		}
	}
}

// TotalCapacity sums the MaxRPS of all active registered workers.
func (r *WorkerRegistry) TotalCapacity() int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var total int64
	for _, w := range r.workers {
		w.mu.RLock()
		if w.State != protocol.WorkerStateDead && w.Limits != nil {
			total += w.Limits.MaxRps
		}
		w.mu.RUnlock()
	}
	return total
}
