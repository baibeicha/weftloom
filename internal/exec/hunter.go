package exec

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/baibeicha/weftloom/internal/config"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

// SLOEvaluator evaluates test metric summaries against SLO targets.
type SLOEvaluator struct {
	SLO config.SLOConfig
}

// SLOResult holds the outcome of an SLO evaluation.
type SLOResult struct {
	Passed     bool
	Violations []string
	Summary    metrics.Summary
	TargetRPS  int
}

// Evaluate checks whether a given metrics.Summary satisfies the configured SLO.
func (s *SLOEvaluator) Evaluate(sum metrics.Summary) SLOResult {
	var violations []string

	if s.SLO.LatencyP50 > 0 && sum.MsgP50 > s.SLO.LatencyP50 {
		violations = append(violations, fmt.Sprintf("p50 latency %v exceeded SLO threshold %v", sum.MsgP50, s.SLO.LatencyP50))
	}
	if s.SLO.LatencyP90 > 0 && sum.MsgP90 > s.SLO.LatencyP90 {
		violations = append(violations, fmt.Sprintf("p90 latency %v exceeded SLO threshold %v", sum.MsgP90, s.SLO.LatencyP90))
	}
	if s.SLO.LatencyP95 > 0 && sum.MsgP95 > s.SLO.LatencyP95 {
		violations = append(violations, fmt.Sprintf("p95 latency %v exceeded SLO threshold %v", sum.MsgP95, s.SLO.LatencyP95))
	}
	if s.SLO.LatencyP99 > 0 && sum.MsgP99 > s.SLO.LatencyP99 {
		violations = append(violations, fmt.Sprintf("p99 latency %v exceeded SLO threshold %v", sum.MsgP99, s.SLO.LatencyP99))
	}
	if s.SLO.LatencyP999 > 0 && sum.MsgP999 > s.SLO.LatencyP999 {
		violations = append(violations, fmt.Sprintf("p99.9 latency %v exceeded SLO threshold %v", sum.MsgP999, s.SLO.LatencyP999))
	}
	if s.SLO.MaxLatency > 0 && sum.MsgMax > s.SLO.MaxLatency {
		violations = append(violations, fmt.Sprintf("max latency %v exceeded SLO threshold %v", sum.MsgMax, s.SLO.MaxLatency))
	}
	if s.SLO.ErrorRate > 0 {
		errRate := 0.0
		if sum.MessagesSent > 0 {
			errRate = float64(sum.TotalErrors) / float64(sum.MessagesSent)
		}
		if errRate > s.SLO.ErrorRate {
			violations = append(violations, fmt.Sprintf("error rate %.2f%% exceeded SLO threshold %.2f%%", errRate*100, s.SLO.ErrorRate*100))
		}
	}

	return SLOResult{
		Passed:     len(violations) == 0,
		Violations: violations,
		Summary:    sum,
		TargetRPS:  sum.TargetRPS,
	}
}

// HunterStepResult captures metrics and SLO verdict for a single RPS hunting window.
type HunterStepResult struct {
	StepIndex int
	TargetRPS int
	Result    SLOResult
}

// HunterReport is the final output of an SLO Capacity Hunter search.
type HunterReport struct {
	SafeCapacityRPS int
	MaxAttemptedRPS int
	StopReason      string
	Steps           []HunterStepResult
	OverallSummary  metrics.Summary
}

// HunterLiveUpdateFunc is a callback invoked during capacity hunting.
type HunterLiveUpdateFunc func(step int, targetRPS int, safeRPS int, live metrics.Summary, completed []HunterStepResult, isDone bool, rep *HunterReport)

// HunterRunner coordinates step-based load increases to automatically discover maximum safe RPS.
type HunterRunner struct {
	hunterCfg    config.HunterConfig
	runnerCfg    RunnerConfig
	worker       StreamWorker
	collector    *metrics.Collector
	OnLiveUpdate HunterLiveUpdateFunc
}

// NewHunterRunner creates a new capacity finding runner.
func NewHunterRunner(hunterCfg config.HunterConfig, runnerCfg RunnerConfig, worker StreamWorker, collector *metrics.Collector) *HunterRunner {
	if hunterCfg.StartRPS <= 0 {
		hunterCfg.StartRPS = 100
	}
	if hunterCfg.StepRPS <= 0 {
		hunterCfg.StepRPS = 100
	}
	if hunterCfg.StepDuration <= 0 {
		hunterCfg.StepDuration = 5 * time.Second
	}
	if hunterCfg.MaxRPS <= 0 {
		hunterCfg.MaxRPS = 50000
	}
	return &HunterRunner{
		hunterCfg: hunterCfg,
		runnerCfg: runnerCfg,
		worker:    worker,
		collector: collector,
	}
}

// Run executes the search loop until SLO breach, max RPS, or context cancellation.
func (h *HunterRunner) Run(ctx context.Context, progressCh chan<- metrics.Summary) (*HunterReport, error) {
	evaluator := &SLOEvaluator{SLO: h.hunterCfg.SLO}

	report := &HunterReport{
		SafeCapacityRPS: 0,
		Steps:           make([]HunterStepResult, 0),
	}

	currentRPS := h.hunterCfg.StartRPS
	stepIdx := 1
	var lastSafeRPS int

	slog.Debug("Starting SLO Capacity Hunter",
		"start_rps", h.hunterCfg.StartRPS,
		"step_rps", h.hunterCfg.StepRPS,
		"step_duration", h.hunterCfg.StepDuration,
		"max_rps", h.hunterCfg.MaxRPS,
	)

	for {
		if ctx.Err() != nil {
			report.StopReason = "Cancelled by user"
			break
		}

		if currentRPS > h.hunterCfg.MaxRPS {
			report.StopReason = fmt.Sprintf("Reached configured Max RPS limit (%d)", h.hunterCfg.MaxRPS)
			break
		}

		report.MaxAttemptedRPS = currentRPS

		slog.Debug("Executing capacity step", "step", stepIdx, "target_rps", currentRPS)

		stepCollector := metrics.NewCollector()
		stepCollector.TargetRPS = currentRPS

		stepRunCfg := h.runnerCfg
		stepRunCfg.RPS = currentRPS
		stepRunCfg.Duration = h.hunterCfg.StepDuration
		stepRunCfg.Count = 0

		stepRunner := NewRunner(stepRunCfg, h.worker, stepCollector)

		stepProgressCh := make(chan metrics.Summary, 20)
		var stepWg sync.WaitGroup
		stepWg.Add(1)

		go func() {
			defer stepWg.Done()
			for sum := range stepProgressCh {
				if progressCh != nil {
					select {
					case progressCh <- sum:
					default:
					}
				}
				if h.OnLiveUpdate != nil {
					h.OnLiveUpdate(stepIdx, currentRPS, lastSafeRPS, sum, report.Steps, false, nil)
				}
			}
		}()

		stepCtx, stepCancel := context.WithTimeout(ctx, h.hunterCfg.StepDuration)
		stepRunner.Run(stepCtx, stepProgressCh)
		stepCancel()
		close(stepProgressCh)
		stepWg.Wait()

		stepSummary := stepCollector.Calculate()
		sloVerdict := evaluator.Evaluate(stepSummary)

		stepResult := HunterStepResult{
			StepIndex: stepIdx,
			TargetRPS: currentRPS,
			Result:    sloVerdict,
		}
		report.Steps = append(report.Steps, stepResult)

		if !sloVerdict.Passed {
			report.StopReason = fmt.Sprintf("SLO violated at %d RPS: %s", currentRPS, strings.Join(sloVerdict.Violations, "; "))
			slog.Debug("Capacity step failed SLO", "step", stepIdx, "rps", currentRPS, "violations", sloVerdict.Violations)
			break
		}

		slog.Debug("Capacity step passed SLO", "step", stepIdx, "rps", currentRPS, "p99", stepSummary.MsgP99)
		lastSafeRPS = currentRPS
		report.SafeCapacityRPS = lastSafeRPS
		currentRPS += h.hunterCfg.StepRPS
		stepIdx++
	}

	if h.collector != nil {
		report.OverallSummary = h.collector.Calculate()
	}

	if h.OnLiveUpdate != nil {
		h.OnLiveUpdate(stepIdx, currentRPS, report.SafeCapacityRPS, metrics.Summary{}, report.Steps, true, report)
	}

	return report, nil
}