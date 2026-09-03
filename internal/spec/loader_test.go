package spec_test

import (
	"archive/zip"
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/baibeicha/weftloom/internal/spec"
	"github.com/baibeicha/weftloom/internal/spec/model"
)

func TestUniversalLoader_ProtoZip(t *testing.T) {
	tempDir := t.TempDir()
	zipPath := filepath.Join(tempDir, "test.zip")

	protoContent := `
syntax = "proto3";
package test;

service TestService {
  rpc Ping (PingRequest) returns (PingResponse);
}

message PingRequest {
  string message = 1;
}

message PingResponse {
  string reply = 1;
}
`
	buf := new(bytes.Buffer)
	zw := zip.NewWriter(buf)
	w, err := zw.Create("service.proto")
	if err != nil {
		t.Fatalf("create zip entry: %v", err)
	}
	if _, err := w.Write([]byte(protoContent)); err != nil {
		t.Fatalf("write zip entry: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip writer: %v", err)
	}

	if err := os.WriteFile(zipPath, buf.Bytes(), 0644); err != nil {
		t.Fatalf("write zip file: %v", err)
	}

	loader := spec.NewUniversalLoader()
	s, err := loader.Load(zipPath)
	if err != nil {
		t.Fatalf("failed to load spec from zip: %v", err)
	}

	if len(s.Services) == 0 {
		t.Fatalf("expected at least 1 service, got 0")
	}

	if s.Services[0].Operations[0].Transport != model.TransportGRPC {
		t.Fatalf("expected transport gRPC, got %v", s.Services[0].Operations[0].Transport)
	}
}
