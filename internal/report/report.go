package report

import "github.com/baibeicha/weftloom/pkg/metrics"

// Reporter renders a load test summary into a specific output format.
type Reporter interface {
	Render(summary metrics.Summary) error
}
