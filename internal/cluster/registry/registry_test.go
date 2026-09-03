package registry

import (
	"testing"
	"time"

	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

type dummyStream struct{}

func (d *dummyStream) Send(*pb.ControllerMessage) error { return nil }

func TestWorkerRegistry_RegisterAndHeartbeat(t *testing.T) {
	reg := NewWorkerRegistry()

	node := &pb.NodeInfo{
		WorkerId: "worker-1",
		Labels:   map[string]string{"zone": "us-east"},
	}
	limits := &pb.WorkerLimits{
		MaxRps: 5000,
	}

	rw, err := reg.Register(node, limits, &dummyStream{})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	if rw.NodeInfo.WorkerId != "worker-1" {
		t.Fatalf("expected worker-1, got %s", rw.NodeInfo.WorkerId)
	}

	if reg.TotalCapacity() != 5000 {
		t.Fatalf("expected capacity 5000, got %d", reg.TotalCapacity())
	}

	snap, ok := reg.Get("worker-1")
	if !ok || snap == nil {
		t.Fatal("worker-1 not found in registry")
	}

	reg.UpdateHeartbeat("worker-1", &pb.WorkerPressure{Saturated: true}, "job-100", 1)
	snap2, _ := reg.Get("worker-1")
	if snap2.Pressure == nil || !snap2.Pressure.Saturated {
		t.Fatal("expected saturated pressure update")
	}
	if snap2.ActiveJobID != "job-100" {
		t.Fatalf("expected active job job-100, got %s", snap2.ActiveJobID)
	}
}

func TestWorkerRegistry_HeartbeatTimeout(t *testing.T) {
	reg := NewWorkerRegistry()

	node := &pb.NodeInfo{WorkerId: "worker-2"}
	limits := &pb.WorkerLimits{MaxRps: 1000}
	_, _ = reg.Register(node, limits, &dummyStream{})

	// Manually age the heartbeat
	reg.workers["worker-2"].LastHeartbeat = time.Now().Add(-10 * time.Second)

	deadCount := 0
	reg.CheckHeartbeats(5*time.Second, func(w *RegisteredWorker) {
		if w.NodeInfo.WorkerId == "worker-2" {
			deadCount++
		}
	})

	if deadCount != 1 {
		t.Fatalf("expected 1 dead worker detected, got %d", deadCount)
	}

	snap, _ := reg.Get("worker-2")
	if snap.State != protocol.WorkerStateDead {
		t.Fatalf("expected worker state DEAD, got %s", snap.State)
	}
}
