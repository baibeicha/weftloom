package celenv

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"cel.dev/cel-go/cel"
	"github.com/google/uuid"
)

// Engine manages CEL environment and program caching.
type Engine struct {
	env      *cel.Env
	programs sync.Map // map[string]cel.Program
}

var (
	defaultEngine *Engine
	once          sync.Once
)

// DefaultEngine returns the global default CEL engine.
func DefaultEngine() *Engine {
	once.Do(func() {
		var err error
		defaultEngine, err = NewEngine()
		if err != nil {
			panic(fmt.Sprintf("failed to initialize CEL engine: %v", err))
		}
	})
	return defaultEngine
}

// NewEngine creates a new CEL evaluation engine with standard variables and functions.
func NewEngine() (*Engine, error) {
	env, err := cel.NewEnv(
		cel.Variable("state", cel.MapType(cel.StringType, cel.DynType)),
		cel.Variable("request", cel.MapType(cel.StringType, cel.DynType)),
		cel.Variable("response", cel.MapType(cel.StringType, cel.DynType)),
		cel.Variable("now", cel.StringType),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL env: %w", err)
	}

	return &Engine{
		env: env,
	}, nil
}

// Compile compiles a CEL expression string or retrieves it from cache.
func (e *Engine) Compile(exprStr string) (cel.Program, error) {
	trimmed := strings.TrimSpace(exprStr)
	if prg, ok := e.programs.Load(trimmed); ok {
		return prg.(cel.Program), nil
	}

	ast, iss := e.env.Compile(trimmed)
	if iss.Err() != nil {
		return nil, fmt.Errorf("cel compilation error in %q: %w", trimmed, iss.Err())
	}

	prg, err := e.env.Program(ast)
	if err != nil {
		return nil, fmt.Errorf("cel program creation error: %w", err)
	}

	e.programs.Store(trimmed, prg)
	return prg, nil
}

// Eval evaluates a CEL expression with the provided variables.
func (e *Engine) Eval(exprStr string, vars map[string]interface{}) (interface{}, error) {
	prg, err := e.Compile(exprStr)
	if err != nil {
		return nil, err
	}

	// Prepare safe defaults for variables if missing
	evalVars := make(map[string]interface{})
	if s, ok := vars["state"]; ok && s != nil {
		evalVars["state"] = s
	} else {
		evalVars["state"] = map[string]interface{}{}
	}

	if r, ok := vars["request"]; ok && r != nil {
		evalVars["request"] = r
	} else {
		evalVars["request"] = map[string]interface{}{}
	}

	if r, ok := vars["response"]; ok && r != nil {
		evalVars["response"] = r
	} else {
		evalVars["response"] = map[string]interface{}{}
	}

	if n, ok := vars["now"]; ok && n != nil {
		evalVars["now"] = n
	} else {
		evalVars["now"] = time.Now().UTC().Format(time.RFC3339Nano)
	}

	out, _, err := prg.Eval(evalVars)
	if err != nil {
		return nil, fmt.Errorf("cel evaluation error in %q: %w", exprStr, err)
	}

	return out.Value(), nil
}

// ApplyTemplates evaluates a map of field_path -> CEL expression and injects results into payload.
func (e *Engine) ApplyTemplates(payload map[string]interface{}, templates map[string]string, state map[string]interface{}) error {
	if len(templates) == 0 {
		return nil
	}

	vars := map[string]interface{}{
		"state":   state,
		"request": payload,
		"now":     time.Now().UTC().Format(time.RFC3339Nano),
	}

	for fieldPath, expr := range templates {
		val, err := e.Eval(expr, vars)
		if err != nil {
			return fmt.Errorf("template %s: %w", fieldPath, err)
		}
		setNestedField(payload, fieldPath, val)
	}

	return nil
}

// ExtractCaptures evaluates a map of state_key -> CEL expression against the response and saves to state.
func (e *Engine) ExtractCaptures(response map[string]interface{}, captures map[string]string, state map[string]interface{}) error {
	if len(captures) == 0 {
		return nil
	}

	vars := map[string]interface{}{
		"state":    state,
		"response": response,
		"now":      time.Now().UTC().Format(time.RFC3339Nano),
	}

	for stateKey, expr := range captures {
		val, err := e.Eval(expr, vars)
		if err != nil {
			return fmt.Errorf("capture %s: %w", stateKey, err)
		}
		state[stateKey] = val
	}

	return nil
}

// GenerateUUID generates a random UUID string.
func GenerateUUID() string {
	return uuid.NewString()
}

// setNestedField sets a value in a nested map by dot-separated path (e.g. "user.profile.id").
func setNestedField(m map[string]interface{}, path string, val interface{}) {
	parts := strings.Split(path, ".")
	current := m
	for i := 0; i < len(parts)-1; i++ {
		part := parts[i]
		if next, ok := current[part].(map[string]interface{}); ok {
			current = next
		} else {
			nextMap := make(map[string]interface{})
			current[part] = nextMap
			current = nextMap
		}
	}
	current[parts[len(parts)-1]] = val
}
