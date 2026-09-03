package errors

import (
	"fmt"
	"testing"
)

func TestGetExitCode(t *testing.T) {
	if code := GetExitCode(nil); code != ExitSuccess {
		t.Errorf("Expected 0 for nil, got %d", code)
	}

	cfgErr := NewConfigError("bad config", nil)
	if code := GetExitCode(cfgErr); code != ExitConfigError {
		t.Errorf("Expected %d for ConfigError, got %d", ExitConfigError, code)
	}

	specErr := NewSpecError("bad proto", nil)
	if code := GetExitCode(specErr); code != ExitSpecError {
		t.Errorf("Expected %d for SpecError, got %d", ExitSpecError, code)
	}

	transErr := NewTransportError("dial failed", nil)
	if code := GetExitCode(transErr); code != ExitTransportError {
		t.Errorf("Expected %d for TransportError, got %d", ExitTransportError, code)
	}

	stdErr := fmt.Errorf("standard error")
	if code := GetExitCode(stdErr); code != ExitGeneralError {
		t.Errorf("Expected %d for std error, got %d", ExitGeneralError, code)
	}
}
