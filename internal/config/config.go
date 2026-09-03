package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/baibeicha/weftloom/internal/errors"
)

// ScenarioStepConfig defines one step in a multi-step user journey.
type ScenarioStepConfig struct {
	Service   string            `yaml:"service"`
	Method    string            `yaml:"method"`
	Target    string            `yaml:"target"`
	Type      string            `yaml:"type"`
	Timeout   time.Duration     `yaml:"timeout"`
	Headers   map[string]string `yaml:"headers"`
	Captures  map[string]string `yaml:"captures"`  // state_var -> CEL expression
	Templates map[string]string `yaml:"templates"` // request_field -> CEL expression
}

// ScenarioConfig defines a weighted scenario with consecutive steps.
type ScenarioConfig struct {
	Name   string               `yaml:"name"`
	Weight int                  `yaml:"weight"`
	Steps  []ScenarioStepConfig `yaml:"steps"`
}

// SLOConfig defines service level objectives for Capacity Hunting and SLA verification.
type SLOConfig struct {
	LatencyP50  time.Duration `yaml:"latency_p50"`
	LatencyP90  time.Duration `yaml:"latency_p90"`
	LatencyP95  time.Duration `yaml:"latency_p95"`
	LatencyP99  time.Duration `yaml:"latency_p99"`
	LatencyP999 time.Duration `yaml:"latency_p999"`
	ErrorRate   float64       `yaml:"error_rate"` // e.g. 0.01 for 1%
	MaxLatency  time.Duration `yaml:"max_latency"`
}

// HunterConfig defines parameters for automated capacity finding (SLO-driven load search).
type HunterConfig struct {
	Enabled      bool          `yaml:"enabled"`
	StartRPS     int           `yaml:"start_rps"`
	StepRPS      int           `yaml:"step_rps"`
	StepDuration time.Duration `yaml:"step_duration"`
	MaxRPS       int           `yaml:"max_rps"`
	SLO          SLOConfig     `yaml:"slo"`
}

// FileConfig holds the declarative test configuration from weft.yaml.
type FileConfig struct {
	Type        string            `yaml:"type"`
	Files       []string          `yaml:"files"`
	Service     string            `yaml:"service"`
	Method      string            `yaml:"method"`
	Target      string            `yaml:"target"`
	Count       int               `yaml:"count"`
	Duration    time.Duration     `yaml:"duration"`
	RPS         int               `yaml:"rps"`
	Concurrency int               `yaml:"concurrency"`
	Timeout     time.Duration     `yaml:"timeout"`
	Seed        int64             `yaml:"seed"`
	Warmup      time.Duration     `yaml:"warmup"`
	Cooldown    time.Duration     `yaml:"cooldown"`
	StreamMode  string            `yaml:"stream_mode"`
	Insecure    bool              `yaml:"insecure"`
	TLSCA         string            `yaml:"tls_ca"`
	TLSCert       string            `yaml:"tls_cert"`
	TLSKey        string            `yaml:"tls_key"`
	TLSServerName string            `yaml:"tls_server_name"`
	Mode          string            `yaml:"mode"`
	DataSource    string            `yaml:"data_source"`
	Headers       map[string]string `yaml:"headers"`
	Profile     string            `yaml:"profile"`
	Output      string            `yaml:"output"`
	HTMLReport  string            `yaml:"html_report"`
	TUI         *bool             `yaml:"tui"`
	Debug       bool              `yaml:"debug"`
	PProfPort   int               `yaml:"pprof_port"`
	Force       bool              `yaml:"force"`

	Scenarios []ScenarioConfig `yaml:"scenarios"`
	Hunter    *HunterConfig    `yaml:"hunter"`
	SLO       *SLOConfig       `yaml:"slo"`
}

// Load reads and parses a YAML configuration file with environment variable expansion.
func Load(path string) (*FileConfig, error) {
	if path == "" {
		path = "weft.yaml"
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.NewConfigError(fmt.Sprintf("failed to read config file %s", path), err)
	}

	expanded := os.ExpandEnv(string(data))

	var cfg FileConfig
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".yaml" || ext == ".yml" || ext == "" {
		if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
			return nil, errors.NewConfigError(fmt.Sprintf("failed to parse YAML config %s", path), err)
		}
	} else {
		return nil, errors.NewConfigError(fmt.Sprintf("unsupported config file extension: %s", ext), nil)
	}

	return &cfg, nil
}
