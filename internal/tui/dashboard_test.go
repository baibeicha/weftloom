package tui

import (
	"strings"
	"testing"
	"time"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

func TestRenderLayoutFormatting(t *testing.T) {
	sum := metrics.Summary{
		RunID:            "9312f2a4-1234-5678-9abc-def012345678",
		Duration:         10002 * time.Millisecond,
		TargetRPS:        10000,
		ActualRPS:        9933.7,
		Deviation:        -0.7,
		MessagesSent:     99360,
		MessagesReceived: 99360,
		TotalErrors:      0,
		SuccessRate:      100.0,
		MsgMin:           time.Microsecond,
		MsgP50:           105 * time.Microsecond,
		MsgP90:           587 * time.Microsecond,
		MsgP95:           712 * time.Microsecond,
		MsgP99:           181887 * time.Microsecond,
		MsgP999:          243775 * time.Microsecond,
		MsgMax:           300031 * time.Microsecond,
		MsgMean:          915 * time.Microsecond,
		RawMsgMin:        time.Microsecond,
		RawMsgP50:        52 * time.Microsecond,
		RawMsgP90:        85 * time.Microsecond,
		RawMsgP95:        507 * time.Microsecond,
		RawMsgP99:        2865 * time.Microsecond,
		RawMsgP999:       123263 * time.Microsecond,
		RawMsgMax:        168703 * time.Microsecond,
		RawMsgMean:       820 * time.Microsecond,
	}

	output := RenderLayout(sum, "EchoService", "Echo", "localhost:50051", "grpc", 100, 10000, true, false)
	t.Logf("\n%s\n", output)

	if !strings.Contains(output, "WEFTLOOM") {
		t.Errorf("expected output to contain WEFTLOOM")
	}
	if !strings.Contains(output, "LATENCY DISTRIBUTION (CO-CORRECTED VS RAW SERVER TIME)") {
		t.Errorf("expected output to contain latency table title")
	}
	if !strings.Contains(output, "p50") || !strings.Contains(output, "p99.9") {
		t.Errorf("expected output to contain percentiles")
	}
}
