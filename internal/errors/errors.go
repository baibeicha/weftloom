package errors

import (
	"errors"
	"fmt"
)

// Exit codes following POSIX and dev_plan specifications
const (
	ExitSuccess        = 0
	ExitGeneralError   = 1
	ExitConfigError    = 2
	ExitSpecError      = 3
	ExitTransportError = 4
	ExitExecutionError = 5
	ExitTimeoutError   = 6
	ExitGenError       = 7
	ExitReportError    = 8
	ExitClusterError   = 9
)

// ErrorKind identifies the category of domain error.
type ErrorKind string

const (
	KindConfig    ErrorKind = "CONFIG_ERROR"
	KindSpec      ErrorKind = "SPEC_ERROR"
	KindTransport ErrorKind = "TRANSPORT_ERROR"
	KindExecution ErrorKind = "EXECUTION_ERROR"
	KindTimeout   ErrorKind = "TIMEOUT_ERROR"
	KindGen       ErrorKind = "GENERATION_ERROR"
	KindReport    ErrorKind = "REPORT_ERROR"
	KindCluster   ErrorKind = "CLUSTER_ERROR"
)

// WeftError represents a structured, domain-typed error.
type WeftError struct {
	Kind     ErrorKind
	Message  string
	Err      error
	ExitCode int
	Details  map[string]interface{}
}

func (e *WeftError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Kind, e.Message, e.Err)
	}
	return fmt.Sprintf("[%s] %s", e.Kind, e.Message)
}

func (e *WeftError) Unwrap() error {
	return e.Err
}

// NewConfigError creates an error related to configuration or flag validation.
func NewConfigError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindConfig,
		Message:  msg,
		Err:      err,
		ExitCode: ExitConfigError,
	}
}

// NewSpecError creates an error related to specification loading, compilation, or schema parsing.
func NewSpecError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindSpec,
		Message:  msg,
		Err:      err,
		ExitCode: ExitSpecError,
	}
}

// NewTransportError creates an error related to network protocols, connectivity, TLS, or RPC calls.
func NewTransportError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindTransport,
		Message:  msg,
		Err:      err,
		ExitCode: ExitTransportError,
	}
}

// NewExecutionError creates an error related to worker execution, task pools, or rate pacing.
func NewExecutionError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindExecution,
		Message:  msg,
		Err:      err,
		ExitCode: ExitExecutionError,
	}
}

// NewTimeoutError creates an error related to deadlines or request timeouts.
func NewTimeoutError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindTimeout,
		Message:  msg,
		Err:      err,
		ExitCode: ExitTimeoutError,
	}
}

// NewGenError creates an error related to data generation or constraint violations.
func NewGenError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindGen,
		Message:  msg,
		Err:      err,
		ExitCode: ExitGenError,
	}
}

// NewReportError creates an error related to report generation or formatting.
func NewReportError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindReport,
		Message:  msg,
		Err:      err,
		ExitCode: ExitReportError,
	}
}

// NewClusterError creates an error related to clustering, allocation, or control plane.
func NewClusterError(msg string, err error) *WeftError {
	return &WeftError{
		Kind:     KindCluster,
		Message:  msg,
		Err:      err,
		ExitCode: ExitClusterError,
	}
}

// GetExitCode extracts the appropriate process exit code from an error.
func GetExitCode(err error) int {
	if err == nil {
		return ExitSuccess
	}
	var weftErr *WeftError
	if errors.As(err, &weftErr) {
		if weftErr.ExitCode != 0 {
			return weftErr.ExitCode
		}
	}
	return ExitGeneralError
}
