package transport

import (
	"context"
	"time"

	"golang.org/x/time/rate"

	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

// Transport defines the common lifecycle and unary invocation interface for all protocols.
type Transport interface {
	// Send executes a single unary request for the specified operation.
	Send(ctx context.Context, op *model.Operation, payload interface{}) (time.Duration, error)
	// Close releases any network connections or pools.
	Close() error
}

// ScenarioTransport defines the interface for stateful, multi-step scenario step execution.
type ScenarioTransport interface {
	ExecuteScenarioStep(ctx context.Context, schema *model.Schema, templates map[string]string, state map[string]interface{}) (time.Duration, map[string]interface{}, error)
}

// StreamTransport defines the interface for streaming operations (client, server, bidi).
type StreamTransport interface {
	RunStream(ctx context.Context, op *model.Operation, sink metrics.EventSink, limiter *rate.Limiter) error
}
