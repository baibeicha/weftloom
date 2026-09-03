package specbundle

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/baibeicha/weftloom/pkg/cluster/pb"
)

func TestSpecBundle_PackValidateUnpack(t *testing.T) {
	tempDir := t.TempDir()

	file1 := filepath.Join(tempDir, "service.proto")
	file2 := filepath.Join(tempDir, "types.proto")

	content1 := []byte("syntax = \"proto3\"; service Test { rpc Call (Req) returns (Resp); }")
	content2 := []byte("syntax = \"proto3\"; message Req {} message Resp {}")

	if err := os.WriteFile(file1, content1, 0644); err != nil {
		t.Fatalf("failed to write file1: %v", err)
	}
	if err := os.WriteFile(file2, content2, 0644); err != nil {
		t.Fatalf("failed to write file2: %v", err)
	}

	bundle, err := Pack("proto", []string{file1}, []string{file1, file2})
	if err != nil {
		t.Fatalf("Pack failed: %v", err)
	}

	if bundle.SpecHash == "" {
		t.Fatal("expected non-empty SpecHash")
	}

	if err := Validate(bundle); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}

	// Test tampering with hash
	tamperedBundle := &pb.SpecBundle{
		Files:       bundle.Files,
		SpecType:    bundle.SpecType,
		Entrypoints: bundle.Entrypoints,
		SpecHash:    "corrupted_hash",
	}
	if err := Validate(tamperedBundle); err == nil {
		t.Fatal("expected Validate to fail on corrupted hash")
	}

	unpackDir := filepath.Join(tempDir, "unpacked")
	entrypoints, err := Unpack(bundle, unpackDir)
	if err != nil {
		t.Fatalf("Unpack failed: %v", err)
	}

	if len(entrypoints) != 1 {
		t.Fatalf("expected 1 entrypoint, got %d", len(entrypoints))
	}

	data1, err := os.ReadFile(entrypoints[0])
	if err != nil {
		t.Fatalf("failed to read unpacked file: %v", err)
	}
	if string(data1) != string(content1) {
		t.Fatalf("content mismatch, expected %s, got %s", content1, data1)
	}
}
