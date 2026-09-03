package exec

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"golang.org/x/time/rate"

	"github.com/baibeicha/weftloom/pkg/celenv"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

// ScenarioStepExecutor defines the execution contract for a single step within a scenario.
type ScenarioStepExecutor interface {
	Execute(ctx context.Context, state map[string]interface{}) (time.Duration, map[string]interface{}, error)
}

// ScenarioStep holds execution details for one step in a scenario.
type ScenarioStep struct {
	Name      string
	Executor  ScenarioStepExecutor
	Captures  map[string]string
	Templates map[string]string
}

// Scenario represents a sequence of steps executed by a virtual user.
type Scenario struct {
	Name   string
	Weight int
	Steps  []ScenarioStep
}

// ScenarioWorker executes a multi-step scenario with persistent per-session state.
type ScenarioWorker struct {
	Scenario Scenario
	Engine   *celenv.Engine
}

// NewScenarioWorker creates a new ScenarioWorker for the given Scenario.
func NewScenarioWorker(scenario Scenario) *ScenarioWorker {
	return &ScenarioWorker{
		Scenario: scenario,
		Engine:   celenv.DefaultEngine(),
	}
}

// Run executes the entire scenario step by step for one virtual user session.
func (sw *ScenarioWorker) Run(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter, scheduledAt time.Time) error {
	actualStart := time.Now()
	sink.RecordStreamOpened(0)

	if !scheduledAt.IsZero() && actualStart.After(scheduledAt) {
		sink.RecordScheduleLag(actualStart.Sub(scheduledAt))
	}

	state := make(map[string]interface{})
	state["session_id"] = uuid.NewString()

	for _, step := range sw.Scenario.Steps {
		if ctx.Err() != nil {
			sink.RecordStreamClosed(time.Since(actualStart))
			return ctx.Err()
		}

		stepStart := time.Now()
		sink.RecordMessageSent()

		stepLatency, respMap, err := step.Executor.Execute(ctx, state)
		if err != nil {
			sink.RecordError(fmt.Errorf("step %s: %w", step.Name, err))
			sink.RecordStreamClosed(time.Since(actualStart))
			return err
		}

		sink.RecordMessageReceived()
		sink.RecordRawLatency(stepLatency)

		correctedLatency := time.Since(stepStart)
		sink.RecordMessageLatency(correctedLatency)

		// Extract captures from response into state using CEL
		if len(step.Captures) > 0 && respMap != nil {
			if err := sw.Engine.ExtractCaptures(respMap, step.Captures, state); err != nil {
				sink.RecordError(fmt.Errorf("step %s captures: %w", step.Name, err))
			}
		}
	}

	sink.RecordStreamClosed(time.Since(actualStart))
	return nil
}
