package exec

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
)

// AdaptiveDegrader monitors runtime scheduler jitter and client latency
// to detect client-side CPU saturation and adjust target rate.
type AdaptiveDegrader struct {
	targetRPS       int32
	currentRPS      int32
	isDegraded      int32
	maxLagThreshold time.Duration
	warnCooldown    time.Time
}

// NewAdaptiveDegrader initializes the adaptive degradation monitor.
func NewAdaptiveDegrader(initialRPS int) *AdaptiveDegrader {
	if initialRPS <= 0 {
		initialRPS = 1000
	}
	return &AdaptiveDegrader{
		targetRPS:       int32(initialRPS),
		currentRPS:      int32(initialRPS),
		maxLagThreshold: 100 * time.Millisecond,
	}
}

// Start launches background monitoring goroutine.
func (a *AdaptiveDegrader) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()

		lastTick := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				expectedInterval := 250 * time.Millisecond
				actualInterval := now.Sub(lastTick)
				jitter := actualInterval - expectedInterval
				lastTick = now

				if jitter > a.maxLagThreshold {
					// Client CPU or runtime is saturated!
					atomic.StoreInt32(&a.isDegraded, 1)
					current := atomic.LoadInt32(&a.currentRPS)
					if current > 10 {
						// Throttle down by 15%
						newRPS := int32(float64(current) * 0.85)
						atomic.StoreInt32(&a.currentRPS, newRPS)

						if time.Since(a.warnCooldown) > 2*time.Second {
							a.warnCooldown = time.Now()
							slog.Warn("Load generator CPU/scheduler saturated; applying adaptive rate degradation to preserve metrics integrity",
								"jitter", jitter,
								"degraded_rps", newRPS,
								"target_rps", atomic.LoadInt32(&a.targetRPS),
							)
						}
					}
				} else if atomic.LoadInt32(&a.isDegraded) == 1 {
					// Recover gradually back to target
					current := atomic.LoadInt32(&a.currentRPS)
					target := atomic.LoadInt32(&a.targetRPS)
					if current < target {
						recovered := int32(float64(current) * 1.1)
						if recovered >= target {
							recovered = target
							atomic.StoreInt32(&a.isDegraded, 0)
						}
						atomic.StoreInt32(&a.currentRPS, recovered)
					}
				}
			}
		}
	}()
}

// GetEffectiveRPS returns the currently recommended RPS limit after adaptive adjustments.
func (a *AdaptiveDegrader) GetEffectiveRPS() int {
	return int(atomic.LoadInt32(&a.currentRPS))
}

// SetTargetRPS updates the user-intended target rate.
func (a *AdaptiveDegrader) SetTargetRPS(rps int) {
	atomic.StoreInt32(&a.targetRPS, int32(rps))
	if atomic.LoadInt32(&a.isDegraded) == 0 {
		atomic.StoreInt32(&a.currentRPS, int32(rps))
	}
}

// IsDegraded reports whether adaptive throttling is active.
func (a *AdaptiveDegrader) IsDegraded() bool {
	return atomic.LoadInt32(&a.isDegraded) == 1
}
