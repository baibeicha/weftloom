package openapi

import (
	"path/filepath"
	"testing"

	"github.com/baibeicha/weftloom/internal/spec/model"
)

func TestLoadOpenAPIFile(t *testing.T) {
	specPath, err := filepath.Abs("../../../testdata/openapi/echo.yaml")
	if err != nil {
		t.Fatalf("Failed to resolve OpenAPI test path: %v", err)
	}

	spec, err := LoadFile(specPath)
	if err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}

	if spec.Name != "Echo REST API" {
		t.Errorf("Expected 'Echo REST API', got %s", spec.Name)
	}

	if len(spec.Services) == 0 {
		t.Fatalf("Expected at least 1 service")
	}

	svc := spec.Services[0]
	if len(svc.Operations) == 0 {
		t.Fatalf("Expected at least 1 operation")
	}

	op := svc.Operations[0]
	if op.Transport != model.TransportHTTP {
		t.Errorf("Expected HTTP transport, got %s", op.Transport)
	}

	if op.Input == nil {
		t.Fatalf("Expected input schema to be parsed")
	}

	if len(op.Input.Fields) != 3 {
		t.Errorf("Expected 3 fields (id, text, count), got %d", len(op.Input.Fields))
	}
}
