package report

import (
	"fmt"
	"io"
	"os"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

type ConsoleReporter struct {
	writer io.Writer
}

func NewConsoleReporter(w io.Writer) *ConsoleReporter {
	if w == nil {
		w = os.Stdout
	}
	return &ConsoleReporter{writer: w}
}

func (r *ConsoleReporter) Render(s metrics.Summary) error {
	s.PrintConsoleTo(r.writer)
	return nil
}

func (r *ConsoleReporter) PrintLive(s metrics.Summary) {
	fmt.Fprintf(r.writer, "\r[Live] Sent: %d | Rcvd: %d | Err: %d | p50: %v | p95: %v | p99: %v       ",
		s.MessagesSent, s.MessagesReceived, s.TotalErrors, s.MsgP50, s.MsgP95, s.MsgP99)
}

func (r *ConsoleReporter) ClearLive() {
	fmt.Fprintf(r.writer, "\r%90s\r", "")
}
