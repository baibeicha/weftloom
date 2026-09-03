package exec

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/ants/v2"
	"golang.org/x/time/rate"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

// StreamWorker represents an execution unit (a stream or a unary request)
// that produces events into an EventSink.
type StreamWorker interface {
	Run(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter, scheduledAt time.Time) error
}

// UnaryWorkerAdapter adapts a simple unary function into a StreamWorker.
type UnaryWorkerAdapter func(ctx context.Context) (time.Duration, error)

func (u UnaryWorkerAdapter) Run(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter, scheduledAt time.Time) error {
	actualStart := time.Now()
	sink.RecordStreamOpened(0)
	sink.RecordMessageSent()

	if !scheduledAt.IsZero() && actualStart.After(scheduledAt) {
		sink.RecordScheduleLag(actualStart.Sub(scheduledAt))
	}

	execLatency, err := u(ctx)

	if err != nil {
		sink.RecordError(err)
	} else {
		sink.RecordMessageReceived()

		// Raw latency is pure network & server duration
		sink.RecordRawLatency(execLatency)

		// Corrected latency includes client queue wait time (Coordinated Omission prevention)
		actualEnd := actualStart.Add(execLatency)
		if scheduledAt.IsZero() {
			scheduledAt = actualStart
		}
		correctedLatency := actualEnd.Sub(scheduledAt)
		sink.RecordMessageLatency(correctedLatency)
	}

	sink.RecordStreamClosed(time.Since(actualStart))
	return nil
}

// RunnerConfig holds the configuration for a load test run.
type RunnerConfig struct {
	Count            int
	Duration         time.Duration
	RPS              int
	Concurrency      int
	Timeout          time.Duration
	IsStream         bool
	Warmup           time.Duration
	Cooldown         time.Duration
	Profile          *LoadProfile
	StopOnErrorRate  float64
	StopOnLatencyP99 time.Duration
}

// Runner is responsible for scheduling tasks according to the config.
type Runner struct {
	cfg        RunnerConfig
	worker     StreamWorker
	collector  *metrics.Collector
	sink       metrics.EventSink
	paused     int32
	dynamicRPS int32
	degrader   *AdaptiveDegrader
}

// NewRunner creates a new load test runner.
func NewRunner(cfg RunnerConfig, worker StreamWorker, collector *metrics.Collector) *Runner {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 50
	}
	if cfg.RPS > 0 && collector != nil {
		collector.TargetRPS = cfg.RPS
	}
	r := &Runner{
		cfg:        cfg,
		worker:     worker,
		collector:  collector,
		sink:       collector,
		dynamicRPS: int32(cfg.RPS),
		degrader:   NewAdaptiveDegrader(cfg.RPS),
	}
	return r
}

// NewRunnerWithSink creates a load test runner that sends events to a generic EventSink.
func NewRunnerWithSink(cfg RunnerConfig, worker StreamWorker, sink metrics.EventSink) *Runner {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 50
	}
	var collector *metrics.Collector
	if c, ok := sink.(*metrics.Collector); ok {
		collector = c
		if cfg.RPS > 0 {
			collector.TargetRPS = cfg.RPS
		}
	}
	r := &Runner{
		cfg:        cfg,
		worker:     worker,
		collector:  collector,
		sink:       sink,
		dynamicRPS: int32(cfg.RPS),
		degrader:   NewAdaptiveDegrader(cfg.RPS),
	}
	return r
}

// Pause pauses the load execution.
func (r *Runner) Pause() {
	atomic.StoreInt32(&r.paused, 1)
}

// Resume resumes the load execution.
func (r *Runner) Resume() {
	atomic.StoreInt32(&r.paused, 0)
}

// TogglePause toggles the pause state.
func (r *Runner) TogglePause() bool {
	if atomic.LoadInt32(&r.paused) == 1 {
		r.Resume()
		return false
	}
	r.Pause()
	return true
}

// IsPaused returns true if load generation is paused.
func (r *Runner) IsPaused() bool {
	return atomic.LoadInt32(&r.paused) == 1
}

// SetRPS dynamically adjusts the target RPS during execution.
func (r *Runner) SetRPS(rps int) {
	if rps < 1 {
		rps = 1
	}
	atomic.StoreInt32(&r.dynamicRPS, int32(rps))
	if r.collector != nil {
		r.collector.TargetRPS = rps
	}
	if r.degrader != nil {
		r.degrader.SetTargetRPS(rps)
	}
}

// GetCurrentTargetRPS returns the active target RPS.
func (r *Runner) GetCurrentTargetRPS() int {
	return int(atomic.LoadInt32(&r.dynamicRPS))
}

// Run executes the load test, optionally reporting live progress on the provided channel.
func (r *Runner) Run(ctx context.Context, progressCh chan<- metrics.Summary) {
	pool, _ := ants.NewPool(r.cfg.Concurrency)
	defer pool.Release()

	if r.degrader != nil && r.cfg.RPS > 0 {
		r.degrader.Start(ctx)
	}

	var limiter *rate.Limiter
	if r.cfg.RPS > 0 {
		burst := r.cfg.RPS / 20
		if burst < 50 {
			burst = 50
		}
		if burst > 1000 {
			burst = 1000
		}
		limiter = rate.NewLimiter(rate.Limit(r.cfg.RPS), burst)
	}

	var wg sync.WaitGroup
	startTime := time.Now()

	// Live reporting ticker
	var tickerWg sync.WaitGroup
	tickerStop := make(chan struct{})
	if progressCh != nil {
		ticker := time.NewTicker(100 * time.Millisecond)
		tickerWg.Add(1)
		go func() {
			defer tickerWg.Done()
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tickerStop:
					return
				case <-ticker.C:
					sum := r.collector.Calculate()
					select {
					case progressCh <- sum:
					default:
					}
				}
			}
		}()
	}

	// Warmup handling
	if r.cfg.Warmup > 0 {
		slog.Info("Starting warmup phase", "duration", r.cfg.Warmup)
		warmupLimiter := rate.NewLimiter(rate.Limit(r.cfg.RPS/2+1), 1)
		warmupCtx, cancel := context.WithTimeout(ctx, r.cfg.Warmup)
		r.runLoop(warmupCtx, pool, warmupLimiter, &wg, startTime, true)
		cancel()
		slog.Info("Warmup phase complete, starting main test")
		startTime = time.Now()
		if r.collector != nil {
			r.collector.StartTime = startTime
		}
	}

	// Main execution
	r.runLoop(ctx, pool, limiter, &wg, startTime, false)

	wg.Wait()
	if r.collector != nil {
		r.collector.EndTime = time.Now()
	}

	if progressCh != nil {
		close(tickerStop)
		tickerWg.Wait()
	}
}

func (r *Runner) runLoop(ctx context.Context, pool *ants.Pool, limiter *rate.Limiter, wg *sync.WaitGroup, startTime time.Time, isWarmup bool) {
	if r.cfg.IsStream {
		// STREAM MODE
		for i := 0; i < r.cfg.Concurrency; i++ {
			wg.Add(1)
			_ = pool.Submit(func() {
				defer func() {
					if rec := recover(); rec != nil {
						if r.sink != nil {
							r.sink.RecordError(fmt.Errorf("worker panic: %v", rec))
						}
					}
					wg.Done()
				}()

				var taskCtx context.Context
				var cancel context.CancelFunc
				if r.cfg.Duration > 0 {
					taskCtx, cancel = context.WithTimeout(ctx, r.cfg.Duration)
				} else {
					taskCtx, cancel = context.WithCancel(ctx)
				}
				defer cancel()

				_ = r.worker.Run(taskCtx, r.sink, limiter, time.Time{})
			})
		}
		return
	}

	// UNARY MODE
	for i := 0; ; i++ {
		if ctx.Err() != nil {
			break
		}

		// Handle pause
		if r.IsPaused() {
			time.Sleep(50 * time.Millisecond)
			continue
		}

		elapsed := time.Since(startTime)
		if r.cfg.Duration > 0 && elapsed >= r.cfg.Duration {
			break
		}
		if r.cfg.Duration == 0 && !isWarmup && i >= r.cfg.Count {
			break
		}

		// Check adaptive degrader or dynamic RPS
		currentDynamicRPS := atomic.LoadInt32(&r.dynamicRPS)
		effectiveRPS := int(currentDynamicRPS)
		if r.degrader != nil && r.degrader.IsDegraded() {
			effectiveRPS = r.degrader.GetEffectiveRPS()
		}

		// Adjust rate if profile is configured
		if r.cfg.Profile != nil {
			targetRPS := r.cfg.Profile.GetTargetRPS(elapsed)
			if targetRPS > 0 {
				effectiveRPS = targetRPS
			}
		}

		if effectiveRPS > 0 {
			burst := effectiveRPS / 20
			if burst < 50 {
				burst = 50
			}
			if burst > 1000 {
				burst = 1000
			}
			if limiter == nil {
				limiter = rate.NewLimiter(rate.Limit(effectiveRPS), burst)
			} else {
				limiter.SetLimit(rate.Limit(effectiveRPS))
				limiter.SetBurst(burst)
			}
		}

		now := time.Now()
		var scheduledAt time.Time

		if limiter != nil {
			res := limiter.Reserve()
			if !res.OK() {
				break
			}
			delay := res.DelayFrom(now)
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					res.Cancel()
					return
				}
				scheduledAt = now.Add(delay)
			} else {
				scheduledAt = now
			}
		} else {
			scheduledAt = now
		}

		wg.Add(1)
		err := pool.Submit(func() {
			defer func() {
				if rec := recover(); rec != nil {
					if r.sink != nil {
						r.sink.RecordError(fmt.Errorf("task panic: %v", rec))
					}
				}
				wg.Done()
			}()

			taskCtx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
			defer cancel()
			_ = r.worker.Run(taskCtx, r.sink, nil, scheduledAt)
		})
		if err != nil {
			wg.Done()
			break
		}
	}
}

// StreamWorkerFunc allows a function to implement StreamWorker.
type StreamWorkerFunc func(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter) error

func (f StreamWorkerFunc) Run(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter, scheduledAt time.Time) error {
	return f(ctx, sink, limiter)
}
