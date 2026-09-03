package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestConfigLoadAndEnvExpansion(t *testing.T) {
	os.Setenv("TEST_TARGET_PORT", "50051")
	defer os.Unsetenv("TEST_TARGET_PORT")

	yamlContent := `
type: proto
files:
  - testdata/proto/echo.proto
service: EchoService
method: Echo
target: localhost:${TEST_TARGET_PORT}
count: 1000
duration: 10s
rps: 500
concurrency: 20
timeout: 2s
seed: 42
warmup: 1s
cooldown: 1s
stream_mode: ping-pong
headers:
  authorization: "Bearer secret-token"
scenarios:
  - name: "CartFlow"
    weight: 10
    steps:
      - method: "Echo"
        captures:
          id: "response.id"
hunter:
  enabled: true
  start_rps: 100
  step_rps: 50
  step_duration: 2s
  max_rps: 1000
  slo:
    latency_p99: 30ms
    error_rate: 0.02
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "weft.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0644); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Type != "proto" {
		t.Errorf("expected type proto, got %s", cfg.Type)
	}
	if cfg.Target != "localhost:50051" {
		t.Errorf("expected target localhost:50051 with env expansion, got %s", cfg.Target)
	}
	if cfg.Count != 1000 {
		t.Errorf("expected count 1000, got %d", cfg.Count)
	}
	if cfg.Duration != 10*time.Second {
		t.Errorf("expected duration 10s, got %v", cfg.Duration)
	}
	if cfg.RPS != 500 {
		t.Errorf("expected rps 500, got %d", cfg.RPS)
	}
	if cfg.Concurrency != 20 {
		t.Errorf("expected concurrency 20, got %d", cfg.Concurrency)
	}
	if cfg.Seed != 42 {
		t.Errorf("expected seed 42, got %d", cfg.Seed)
	}
	if cfg.Headers["authorization"] != "Bearer secret-token" {
		t.Errorf("expected auth header, got %s", cfg.Headers["authorization"])
	}
	if len(cfg.Scenarios) != 1 || cfg.Scenarios[0].Name != "CartFlow" {
		t.Errorf("expected scenario CartFlow, got %v", cfg.Scenarios)
	}
	if cfg.Hunter == nil || !cfg.Hunter.Enabled || cfg.Hunter.SLO.LatencyP99 != 30*time.Millisecond {
		t.Errorf("expected hunter with p99 30ms, got %v", cfg.Hunter)
	}
}