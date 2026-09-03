package report

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

func sampleSummary() metrics.Summary {
	return metrics.Summary{
		RunID:            "test-run-12345",
		Duration:         5 * time.Second,
		TargetRPS:        1000,
		ActualRPS:        995.5,
		Deviation:        -0.45,
		StreamsOpened:    10,
		StreamsClosed:    10,
		ActiveStreams:    0,
		MessagesSent:     5000,
		MessagesReceived: 4995,
		TotalErrors:      5,
		SuccessRate:      99.9,
		MsgMin:           500 * time.Microsecond,
		MsgMax:           25 * time.Millisecond,
		MsgMean:          2 * time.Millisecond,
		MsgP50:           1500 * time.Microsecond,
		MsgP90:           3 * time.Millisecond,
		MsgP95:           5 * time.Millisecond,
		MsgP99:           12 * time.Millisecond,
		MsgP999:          20 * time.Millisecond,
		RawMsgMin:        400 * time.Microsecond,
		RawMsgMax:        20 * time.Millisecond,
		RawMsgMean:       1800 * time.Microsecond,
		RawMsgP50:        1200 * time.Microsecond,
		RawMsgP90:        2500 * time.Microsecond,
		RawMsgP95:        4 * time.Millisecond,
		RawMsgP99:        10 * time.Millisecond,
		RawMsgP999:       18 * time.Millisecond,
		Errors:           map[string]int{"timeout": 5},
		ErrorClasses:     map[string]int{"TIMEOUT": 5},
	}
}

func TestJSONReporter(t *testing.T) {
	var buf bytes.Buffer
	rep := NewJSONReporter(&buf, true)

	sum := sampleSummary()
	if err := rep.Render(sum); err != nil {
		t.Fatalf("JSONReporter.Render failed: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &parsed); err != nil {
		t.Fatalf("failed to unmarshal JSON report: %v", err)
	}

	if parsed["run_id"] != "test-run-12345" {
		t.Errorf("expected run_id test-run-12345, got %v", parsed["run_id"])
	}
}

func TestConsoleReporter(t *testing.T) {
	var buf bytes.Buffer
	rep := NewConsoleReporter(&buf)

	sum := sampleSummary()
	if err := rep.Render(sum); err != nil {
		t.Fatalf("ConsoleReporter.Render failed: %v", err)
	}

	output := buf.String()
	if !strings.Contains(output, "WEFTLOOM LOAD REPORT") {
		t.Errorf("expected header in console report")
	}
	if !strings.Contains(output, "test-run-12345") {
		t.Errorf("expected run_id in console report")
	}
}

func TestHTMLReporter(t *testing.T) {
	var buf bytes.Buffer
	rep := NewHTMLReporter(&buf, "Weftloom Test Report")

	sum := sampleSummary()
	if err := rep.Render(sum); err != nil {
		t.Fatalf("HTMLReporter.Render failed: %v", err)
	}

	output := buf.String()
	if !strings.Contains(output, "<!DOCTYPE html>") {
		t.Errorf("expected valid HTML doctype")
	}
	if !strings.Contains(output, "Weftloom Test Report") {
		t.Errorf("expected title in HTML")
	}
	if !strings.Contains(output, "test-run-12345") {
		t.Errorf("expected run id in HTML")
	}
	if !strings.Contains(output, "Chart") {
		t.Errorf("expected chart script in HTML")
	}
}