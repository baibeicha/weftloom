package cli

import (
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/baibeicha/weftloom/internal/errors"
)

// ValidateSecurityGuards enforces safety limits to prevent accidental DDoS attacks against production / remote systems.
func ValidateSecurityGuards(target string, rps int, concurrency int, count int, duration time.Duration, force bool) error {
	if force {
		return nil
	}

	// 1. Extreme Concurrency Limit
	if concurrency > 10000 {
		return errors.NewExecutionError(
			fmt.Sprintf("concurrency of %d workers exceeds safe default limit (10000). Pass --force to override.", concurrency),
			nil,
		)
	}

	// 2. Remote / External Target Protection
	if isExternalTarget(target) {
		isHeavyLoad := rps > 1000 || concurrency > 100 || duration > 5*time.Minute || (rps == 0 && count > 5000)
		if isHeavyLoad {
			return errors.NewExecutionError(
				fmt.Sprintf("Target '%s' is an external/remote endpoint.\nRunning high-load testing (RPS: %d, Concurrency: %d, Duration: %v, Count: %d) without explicit confirmation is restricted to protect remote infrastructure.\nTo bypass this safety guard, specify the --force flag.", target, rps, concurrency, duration, count),
				nil,
			)
		}
	}

	return nil
}

// isExternalTarget returns true if the target address points to a public / non-local network.
func isExternalTarget(target string) bool {
	host := extractHost(target)
	if host == "" {
		return false
	}

	lower := strings.ToLower(host)

	// Known local hostnames & domain suffixes
	if lower == "localhost" ||
		lower == "127.0.0.1" ||
		lower == "::1" ||
		lower == "0.0.0.0" ||
		lower == "::" ||
		lower == "host.docker.internal" ||
		strings.HasSuffix(lower, ".local") ||
		strings.HasSuffix(lower, ".test") ||
		strings.HasSuffix(lower, ".example") ||
		strings.HasSuffix(lower, ".invalid") ||
		strings.HasSuffix(lower, ".localhost") ||
		strings.HasSuffix(lower, ".internal") {
		return false
	}

	// Parse as IP address
	ip := net.ParseIP(host)
	if ip != nil {
		if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsUnspecified() {
			return false
		}
		return true
	}

	// Any other named domain (e.g. google.com, api.myprod.com) is considered external
	return true
}

func extractHost(target string) string {
	target = strings.TrimSpace(target)
	if target == "" {
		return ""
	}

	// If contains protocol scheme (http://, grpc://, ws://)
	if strings.Contains(target, "://") {
		u, err := url.Parse(target)
		if err == nil && u.Hostname() != "" {
			return u.Hostname()
		}
	}

	// Otherwise format is usually host:port or host
	host, _, err := net.SplitHostPort(target)
	if err == nil {
		return host
	}

	return target
}
