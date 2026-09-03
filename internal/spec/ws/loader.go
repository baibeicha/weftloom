package ws

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"

	"github.com/baibeicha/weftloom/internal/spec/model"
)

type Config struct {
	WebSocket struct {
		URL      string            `yaml:"url"`
		Headers  map[string]string `yaml:"headers"`
		Mode     string            `yaml:"mode"`
		Messages []struct {
			Template string `yaml:"template"`
			Match    struct {
				RequestField  string `yaml:"request_field"`
				ResponseField string `yaml:"response_field"`
			} `yaml:"match"`
		} `yaml:"messages"`
	} `yaml:"websocket"`
}

// Loader loads WebSocket scenario specifications.
type Loader struct{}

// Load reads WebSocket scenario YAML files and maps them to a universal model.Spec.
func (l *Loader) Load(paths ...string) (*model.Spec, error) {
	return Load(paths...)
}

// Load reads WebSocket scenario YAML files and maps them to a universal model.Spec.
func Load(paths ...string) (*model.Spec, error) {
	if len(paths) == 0 {
		return nil, fmt.Errorf("no websocket config paths provided")
	}
	return LoadFile(paths[0])
}

// LoadFile reads a WebSocket scenario YAML and maps it to a universal model.Spec.
func LoadFile(path string) (*model.Spec, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("parse ws config: %w", err)
	}

	if cfg.WebSocket.URL == "" {
		return nil, fmt.Errorf("websocket.url is required")
	}

	op := model.Operation{
		Name:          "scenario",
		Transport:     model.TransportWS,
		Streaming:     model.StreamingBidi,
		RawDescriptor: &cfg,
	}

	return &model.Spec{
		Name: "WebSocket",
		Services: []model.Service{
			{
				Name:       "DefaultService",
				Operations: []model.Operation{op},
			},
		},
	}, nil
}
