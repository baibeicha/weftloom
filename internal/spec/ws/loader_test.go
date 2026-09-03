package ws

import (
	"path/filepath"
	"testing"

	"github.com/baibeicha/weftloom/internal/spec/model"
)

func TestLoadWSFile(t *testing.T) {
	wsPath, err := filepath.Abs("../../../testdata/ws/echo.yaml")
	if err != nil {
		t.Fatalf("Failed to resolve WS test path: %v", err)
	}

	spec, err := LoadFile(wsPath)
	if err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}

	if spec.Name != "WebSocket" {
		t.Errorf("Expected 'WebSocket', got %s", spec.Name)
	}

	if len(spec.Services) != 1 {
		t.Fatalf("Expected 1 service, got %d", len(spec.Services))
	}

	op := spec.Services[0].Operations[0]
	if op.Transport != model.TransportWS {
		t.Errorf("Expected WS transport, got %s", op.Transport)
	}

	if op.Streaming != model.StreamingBidi {
		t.Errorf("Expected Bidi streaming for WS, got %v", op.Streaming)
	}
}
