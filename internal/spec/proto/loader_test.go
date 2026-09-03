package proto

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/baibeicha/weftloom/internal/spec/model"
)

func TestLoadFile(t *testing.T) {
	protoPath, err := filepath.Abs("../../../testdata/proto/echo.proto")
	if err != nil {
		t.Fatalf("Failed to resolve test file path: %v", err)
	}

	spec, err := LoadFile(protoPath)
	if err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}

	if spec.Name != "echo.v1" {
		t.Errorf("Expected package 'echo.v1', got %s", spec.Name)
	}

	if len(spec.Services) != 1 {
		t.Fatalf("Expected 1 service, got %d", len(spec.Services))
	}

	svc := spec.Services[0]
	if svc.Name != "EchoService" {
		t.Errorf("Expected service 'EchoService', got '%s'", svc.Name)
	}

	if len(svc.Operations) != 2 {
		t.Fatalf("Expected 2 operations (Echo + StreamEcho), got %d", len(svc.Operations))
	}

	op := svc.Operations[0]
	if op.Name != "Echo" {
		t.Errorf("Expected operation 'Echo', got '%s'", op.Name)
	}

	if op.Transport != model.TransportGRPC {
		t.Errorf("Expected transport GRPC, got '%s'", op.Transport)
	}

	if op.Input.Name != "echo.v1.EchoRequest" {
		t.Errorf("Expected input type 'echo.v1.EchoRequest', got '%s'", op.Input.Name)
	}

	if len(op.Input.Fields) != 3 {
		t.Errorf("Expected 3 fields in EchoRequest, got %d", len(op.Input.Fields))
	}

	if op.Output.Name != "echo.v1.EchoResponse" {
		t.Errorf("Expected output type 'echo.v1.EchoResponse', got '%s'", op.Output.Name)
	}
}

func TestLoadDirectory(t *testing.T) {
	dirPath, err := filepath.Abs("../../../testdata/proto")
	if err != nil {
		t.Fatalf("Failed to resolve test dir path: %v", err)
	}

	spec, err := LoadFile(dirPath)
	if err != nil {
		t.Fatalf("LoadFile on directory failed: %v", err)
	}

	if len(spec.Services) == 0 {
		t.Fatalf("Expected services to be loaded from directory")
	}
}

func TestPGVValidation(t *testing.T) {
	tempDir := t.TempDir()
	protoFile := filepath.Join(tempDir, "pgv_test.proto")

	content := `syntax = "proto3";
package test.pgv;

import "validate/validate.proto";

service PGVService {
  rpc Check (CheckRequest) returns (CheckResponse);
}

message CheckRequest {
  string email = 1 [(validate.rules).string.email = true];
  string code = 2 [(validate.rules).string = {min_len: 4, max_len: 8}];
  int64 count = 3 [(validate.rules).int64 = {gt: 10, lte: 100}];
}

message CheckResponse {
  bool ok = 1;
}
`
	if err := os.WriteFile(protoFile, []byte(content), 0644); err != nil {
		t.Fatalf("write pgv proto: %v", err)
	}

	loader := &Loader{}
	spec, err := loader.Load(protoFile)
	if err != nil {
		t.Fatalf("load pgv proto failed: %v", err)
	}

	if len(spec.Services) != 1 {
		t.Fatalf("expected 1 service, got %d", len(spec.Services))
	}

	fields := spec.Services[0].Operations[0].Input.Fields
	if len(fields) != 3 {
		t.Fatalf("expected 3 fields, got %d", len(fields))
	}

	// Check email constraint
	if fields[0].Constraints == nil || fields[0].Constraints.Format == nil || *fields[0].Constraints.Format != "email" {
		t.Errorf("expected email format constraint on field 0, got %+v", fields[0].Constraints)
	}

	// Check code constraint (min_len: 4, max_len: 8)
	if fields[1].Constraints == nil || fields[1].Constraints.MinLen == nil || *fields[1].Constraints.MinLen != 4 ||
		fields[1].Constraints.MaxLen == nil || *fields[1].Constraints.MaxLen != 8 {
		t.Errorf("expected min_len 4 max_len 8 on field 1, got %+v", fields[1].Constraints)
	}

	// Check count constraint (gt: 10, lte: 100)
	if fields[2].Constraints == nil || fields[2].Constraints.Gt == nil || *fields[2].Constraints.Gt != 10 ||
		fields[2].Constraints.Lte == nil || *fields[2].Constraints.Lte != 100 {
		t.Errorf("expected gt 10 lte 100 on field 2, got %+v", fields[2].Constraints)
	}
}
