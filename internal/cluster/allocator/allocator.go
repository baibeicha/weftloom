package allocator

import (
	"fmt"
	"sort"

	"github.com/baibeicha/weftloom/internal/cluster/registry"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

// Request defines the input parameters for load distribution.
type Request struct {
	JobID          string
	Epoch          int64
	TargetRPS      int64
	Concurrency    int
	DurationMs     int64
	BaseSeed       int64
	SpecHash       string
	SpecBundle     *pb.SpecBundle
	JobConfigYAML  string
	Algorithm      string            // equal, capacity, labels
	CapacityMode   string            // strict, best_effort, capped
	TargetLabels   map[string]string // required worker labels
	AllowLocalNode bool              // allow worker with role=controller
}

// Result holds the generated assignments and allocation metadata.
type Result struct {
	Assignments  map[string]*pb.Assignment
	EffectiveRPS int64
	DeficitRPS   int64
	WorkersTotal int32
}

// Allocator is responsible for distributing load among registered workers.
type Allocator struct{}

// New creates a new Allocator.
func New() *Allocator {
	return &Allocator{}
}

// Allocate calculates assignments for eligible workers based on the request.
func (a *Allocator) Allocate(req Request, workers []*registry.RegisteredWorker) (*Result, error) {
	if req.JobID == "" {
		return nil, errors.NewConfigError("job ID is required for allocation", nil)
	}
	if req.TargetRPS <= 0 {
		req.TargetRPS = 1
	}
	if req.Concurrency <= 0 {
		req.Concurrency = 50
	}
	if req.Algorithm == "" {
		req.Algorithm = protocol.AllocEqual
	}
	if req.CapacityMode == "" {
		req.CapacityMode = protocol.CapStrict
	}

	// 1. Filter eligible candidates
	candidates := make([]*registry.RegisteredWorker, 0)
	for _, w := range workers {
		if w.State == protocol.WorkerStateDead {
			continue
		}

		labels := make(map[string]string)
		if w.NodeInfo != nil && w.NodeInfo.Labels != nil {
			labels = w.NodeInfo.Labels
		}

		// Filter out controller-local worker if not allowed
		if labels[protocol.LabelRole] == protocol.RoleController && !req.AllowLocalNode {
			continue
		}

		// Label matching
		matches := true
		for k, v := range req.TargetLabels {
			if labels[k] != v {
				matches = false
				break
			}
		}
		if !matches {
			continue
		}

		candidates = append(candidates, w)
	}

	if len(candidates) == 0 {
		return nil, errors.NewClusterError("no eligible workers available for assignment", nil)
	}

	// 2. Sort candidates: external workers first, controller-local workers last, then by worker_id
	sort.Slice(candidates, func(i, j int) bool {
		iLabels := candidates[i].NodeInfo.GetLabels()
		jLabels := candidates[j].NodeInfo.GetLabels()
		iIsController := iLabels != nil && iLabels[protocol.LabelRole] == protocol.RoleController
		jIsController := jLabels != nil && jLabels[protocol.LabelRole] == protocol.RoleController
		if iIsController != jIsController {
			return !iIsController // non-controller first
		}
		return candidates[i].NodeInfo.WorkerId < candidates[j].NodeInfo.WorkerId
	})

	// 3. Compute total cluster capacity for candidates
	var totalClusterCapacity int64
	for _, w := range candidates {
		if w.Limits != nil && w.Limits.MaxRps > 0 {
			totalClusterCapacity += w.Limits.MaxRps
		} else {
			// If worker has no explicit MaxRPS limit, treat as high capacity
			totalClusterCapacity += 1000000
		}
	}

	// 4. Evaluate capacity mode
	targetRPS := req.TargetRPS
	var deficitRPS int64

	if totalClusterCapacity < targetRPS {
		deficit := targetRPS - totalClusterCapacity
		switch req.CapacityMode {
		case protocol.CapStrict:
			return nil, errors.NewClusterError(
				fmt.Sprintf("insufficient cluster capacity: requested %d RPS, available %d RPS (deficit %d)",
					targetRPS, totalClusterCapacity, deficit),
				nil,
			)
		case protocol.CapBestEffort:
			deficitRPS = deficit
			targetRPS = totalClusterCapacity
		case protocol.CapCapped:
			targetRPS = totalClusterCapacity
		default:
			return nil, errors.NewConfigError(fmt.Sprintf("unknown capacity mode: %s", req.CapacityMode), nil)
		}
	}

	// 5. Distribute load based on algorithm
	workersCount := int32(len(candidates))
	assignedRPSMap := make(map[string]int64)

	switch req.Algorithm {
	case protocol.AllocEqual, protocol.AllocLabels:
		base := targetRPS / int64(workersCount)
		rem := targetRPS % int64(workersCount)
		for i, w := range candidates {
			share := base
			if int64(i) < rem {
				share++
			}
			// Cap at local limit if specified
			if w.Limits != nil && w.Limits.MaxRps > 0 && share > w.Limits.MaxRps {
				share = w.Limits.MaxRps
			}
			assignedRPSMap[w.NodeInfo.WorkerId] = share
		}

	case protocol.AllocCapacity:
		if totalClusterCapacity == 0 {
			totalClusterCapacity = 1
		}
		var allocated int64
		for _, w := range candidates {
			wCap := int64(1000000)
			if w.Limits != nil && w.Limits.MaxRps > 0 {
				wCap = w.Limits.MaxRps
			}
			share := (targetRPS * wCap) / totalClusterCapacity
			if share < 1 && targetRPS > 0 {
				share = 1
			}
			if w.Limits != nil && w.Limits.MaxRps > 0 && share > w.Limits.MaxRps {
				share = w.Limits.MaxRps
			}
			assignedRPSMap[w.NodeInfo.WorkerId] = share
			allocated += share
		}
		// Adjust any rounding residue on first workers with spare capacity
		if allocated < targetRPS {
			diff := targetRPS - allocated
			for _, w := range candidates {
				if diff <= 0 {
					break
				}
				cur := assignedRPSMap[w.NodeInfo.WorkerId]
				maxAllowed := int64(1000000)
				if w.Limits != nil && w.Limits.MaxRps > 0 {
					maxAllowed = w.Limits.MaxRps
				}
				if cur < maxAllowed {
					add := maxAllowed - cur
					if add > diff {
						add = diff
					}
					assignedRPSMap[w.NodeInfo.WorkerId] += add
					diff -= add
				}
			}
		}

	default:
		return nil, errors.NewConfigError(fmt.Sprintf("unknown allocation algorithm: %s", req.Algorithm), nil)
	}

	// 6. Build Assignment protobufs for each candidate
	concurrencyPerWorker := req.Concurrency / len(candidates)
	if concurrencyPerWorker < 1 {
		concurrencyPerWorker = 1
	}

	var effectiveRPS int64
	assignments := make(map[string]*pb.Assignment)

	for idx, w := range candidates {
		wID := w.NodeInfo.WorkerId
		wRPS := assignedRPSMap[wID]
		effectiveRPS += wRPS

		// Derive deterministic unique seed per worker
		const seedMultiplier int64 = -7046029254386353131 // 0x9e3779b97f4a7c15
		workerSeed := req.BaseSeed ^ (int64(idx) * seedMultiplier)

		maxSenders := int32(concurrencyPerWorker)
		maxInflight := int32(concurrencyPerWorker * 2)
		maxConns := int32(concurrencyPerWorker)
		maxStreams := int32(concurrencyPerWorker)

		if w.Limits != nil {
			if w.Limits.MaxSenders > 0 && maxSenders > w.Limits.MaxSenders {
				maxSenders = w.Limits.MaxSenders
			}
			if w.Limits.MaxInflight > 0 && maxInflight > w.Limits.MaxInflight {
				maxInflight = w.Limits.MaxInflight
			}
			if w.Limits.MaxConnections > 0 && maxConns > w.Limits.MaxConnections {
				maxConns = w.Limits.MaxConnections
			}
			if w.Limits.MaxStreams > 0 && maxStreams > w.Limits.MaxStreams {
				maxStreams = w.Limits.MaxStreams
			}
		}

		assignments[wID] = &pb.Assignment{
			JobId:          req.JobID,
			Epoch:          req.Epoch,
			WorkerId:       wID,
			WorkerIndex:    int32(idx),
			WorkersTotal:   workersCount,
			TargetRps:      wRPS,
			MaxSenders:     maxSenders,
			MaxInflight:    maxInflight,
			MaxConnections: maxConns,
			MaxStreams:     maxStreams,
			Seed:           workerSeed,
			DurationMs:     req.DurationMs,
			SpecHash:       req.SpecHash,
			SpecBundle:     req.SpecBundle,
			JobConfigYaml:  req.JobConfigYAML,
		}
	}

	return &Result{
		Assignments:  assignments,
		EffectiveRPS: effectiveRPS,
		DeficitRPS:   deficitRPS,
		WorkersTotal: workersCount,
	}, nil
}
