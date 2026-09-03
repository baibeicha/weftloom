package protocol

import "time"

const (
	// Default timings
	DefaultHeartbeatInterval = 2 * time.Second
	DefaultHeartbeatTimeout  = 6 * time.Second
	DefaultReadinessTimeout  = 10 * time.Second
	DefaultStartDelay        = 1 * time.Second
	DefaultMaxStartSkew      = 500 * time.Millisecond
	DefaultMetricsWindow     = 1 * time.Second

	// Worker states
	WorkerStateReady = "READY"
	WorkerStateBusy  = "BUSY"
	WorkerStateDead  = "DEAD"

	// Allocation algorithms
	AllocEqual    = "equal"
	AllocCapacity = "capacity"
	AllocLabels   = "labels"

	// Capacity policies
	CapStrict     = "strict"
	CapBestEffort = "best_effort"
	CapCapped     = "capped"

	// Standard Labels
	LabelRole      = "role"
	RoleController = "controller"
	RoleWorker     = "worker"
	LabelZone      = "zone"
	LabelEnv       = "env"

	// Auth metadata header
	AuthHeader = "authorization"
	AuthBearer = "Bearer "
)
