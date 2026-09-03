package cli

import (
	"testing"
	"time"
)

func TestSafetyGuards(t *testing.T) {
	tests := []struct {
		name        string
		target      string
		rps         int
		concurrency int
		count       int
		duration    time.Duration
		force       bool
		shouldError bool
	}{
		{
			name:        "Localhost heavy load allowed",
			target:      "localhost:50051",
			rps:         5000,
			concurrency: 500,
			count:       10000,
			force:       false,
			shouldError: false,
		},
		{
			name:        "127.0.0.1 heavy load allowed",
			target:      "http://127.0.0.1:8080",
			rps:         10000,
			concurrency: 1000,
			count:       50000,
			force:       false,
			shouldError: false,
		},
		{
			name:        "Private IP heavy load allowed",
			target:      "192.168.1.50:50051",
			rps:         2000,
			concurrency: 200,
			count:       50000,
			force:       false,
			shouldError: false,
		},
		{
			name:        "External domain low load allowed",
			target:      "api.example.com:443",
			rps:         10,
			concurrency: 5,
			count:       50,
			duration:    10 * time.Second,
			force:       false,
			shouldError: false,
		},
		{
			name:        "External domain high RPS blocked without force",
			target:      "api.production.com:443",
			rps:         2000,
			concurrency: 50,
			duration:    10 * time.Second,
			force:       false,
			shouldError: true,
		},
		{
			name:        "External domain high Concurrency blocked without force",
			target:      "https://api.production.com/v1",
			rps:         100,
			concurrency: 200,
			duration:    10 * time.Second,
			force:       false,
			shouldError: true,
		},
		{
			name:        "External domain heavy load allowed with --force",
			target:      "https://api.production.com/v1",
			rps:         5000,
			concurrency: 500,
			duration:    10 * time.Minute,
			force:       true,
			shouldError: false,
		},
		{
			name:        "Extreme concurrency blocked without force",
			target:      "localhost:50051",
			rps:         1000,
			concurrency: 20000,
			force:       false,
			shouldError: true,
		},
		{
			name:        "Extreme concurrency allowed with force",
			target:      "localhost:50051",
			rps:         1000,
			concurrency: 20000,
			force:       true,
			shouldError: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateSecurityGuards(tc.target, tc.rps, tc.concurrency, tc.count, tc.duration, tc.force)
			if tc.shouldError && err == nil {
				t.Errorf("expected error for test case %q, but got nil", tc.name)
			}
			if !tc.shouldError && err != nil {
				t.Errorf("unexpected error for test case %q: %v", tc.name, err)
			}
		})
	}
}
