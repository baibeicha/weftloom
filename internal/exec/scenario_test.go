package exec

import (
	"context"
	"testing"
	"time"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

type mockStepExecutor struct {
	name       string
	handleFunc func(ctx context.Context, state map[string]interface{}) (time.Duration, map[string]interface{}, error)
}

func (m *mockStepExecutor) Execute(ctx context.Context, state map[string]interface{}) (time.Duration, map[string]interface{}, error) {
	return m.handleFunc(ctx, state)
}

func TestScenarioWorkerStatePassing(t *testing.T) {
	var step1Called, step2Called bool
	var capturedInStep2 string

	step1 := ScenarioStep{
		Name: "CreateCart",
		Executor: &mockStepExecutor{
			name: "CreateCart",
			handleFunc: func(ctx context.Context, state map[string]interface{}) (time.Duration, map[string]interface{}, error) {
				step1Called = true
				return 10 * time.Millisecond, map[string]interface{}{
					"id": "cart-uuid-777",
				}, nil
			},
		},
		Captures: map[string]string{
			"cart_id": "response.id",
		},
	}

	step2 := ScenarioStep{
		Name: "AddItem",
		Executor: &mockStepExecutor{
			name: "AddItem",
			handleFunc: func(ctx context.Context, state map[string]interface{}) (time.Duration, map[string]interface{}, error) {
				step2Called = true
				if cid, ok := state["cart_id"].(string); ok {
					capturedInStep2 = cid
				}
				return 15 * time.Millisecond, map[string]interface{}{
					"status": "ITEM_ADDED",
				}, nil
			},
		},
		Templates: map[string]string{
			"cart_id": "state.cart_id",
		},
	}

	scenario := Scenario{
		Name:  "CheckoutFlow",
		Steps: []ScenarioStep{step1, step2},
	}

	worker := NewScenarioWorker(scenario)
	collector := metrics.NewCollector()

	err := worker.Run(context.Background(), collector, nil, time.Now())
	if err != nil {
		t.Fatalf("ScenarioWorker failed: %v", err)
	}

	if !step1Called || !step2Called {
		t.Errorf("expected both steps called, got step1=%v, step2=%v", step1Called, step2Called)
	}

	if capturedInStep2 != "cart-uuid-777" {
		t.Errorf("expected cart_id cart-uuid-777 passed to step2, got %q", capturedInStep2)
	}

	sum := collector.Calculate()
	if sum.MessagesSent != 2 || sum.MessagesReceived != 2 {
		t.Errorf("expected 2 sent and 2 received messages, got sent=%d, rcvd=%d", sum.MessagesSent, sum.MessagesReceived)
	}
}
