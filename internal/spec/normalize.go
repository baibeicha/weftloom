package spec

import (
	"fmt"

	"github.com/baibeicha/weftloom/internal/spec/model"
)

// Index holds an indexed lookup table of services, operations, and types.
type Index struct {
	Services   map[string]*model.Service
	Operations map[string]*model.Operation
	Types      map[string]*model.Schema
}

// Normalize inspects and normalizes a model.Spec, verifying circular references and building an index.
func Normalize(spec *model.Spec) (*Index, error) {
	if spec == nil {
		return nil, fmt.Errorf("spec cannot be nil")
	}

	idx := &Index{
		Services:   make(map[string]*model.Service),
		Operations: make(map[string]*model.Operation),
		Types:      make(map[string]*model.Schema),
	}

	for i := range spec.Services {
		svc := &spec.Services[i]
		if svc.Name == "" {
			return nil, fmt.Errorf("service missing name at index %d", i)
		}
		idx.Services[svc.Name] = svc
		idx.Services[spec.Name+"."+svc.Name] = svc

		for j := range svc.Operations {
			op := &svc.Operations[j]
			if op.Name == "" {
				return nil, fmt.Errorf("operation missing name in service %s", svc.Name)
			}
			fullOpKey := fmt.Sprintf("%s.%s", svc.Name, op.Name)
			idx.Operations[fullOpKey] = op
			idx.Operations[op.Name] = op

			if op.Input != nil {
				if err := indexSchema(op.Input, idx.Types, make(map[string]bool)); err != nil {
					return nil, fmt.Errorf("invalid input schema for operation %s: %w", op.Name, err)
				}
			}
			if op.Output != nil {
				if err := indexSchema(op.Output, idx.Types, make(map[string]bool)); err != nil {
					return nil, fmt.Errorf("invalid output schema for operation %s: %w", op.Name, err)
				}
			}
		}
	}

	return idx, nil
}

func indexSchema(s *model.Schema, typeMap map[string]*model.Schema, visited map[string]bool) error {
	if s == nil {
		return nil
	}

	if s.Name != "" {
		if visited[s.Name] {
			return nil // Cycle detected safely, terminate recursion
		}
		visited[s.Name] = true
		defer func() { delete(visited, s.Name) }()

		typeMap[s.Name] = s
	}

	for _, f := range s.Fields {
		if f.Schema != nil {
			if err := indexSchema(f.Schema, typeMap, visited); err != nil {
				return err
			}
		}
	}

	if s.Items != nil {
		if err := indexSchema(s.Items, typeMap, visited); err != nil {
			return err
		}
	}
	if s.MapKey != nil {
		if err := indexSchema(s.MapKey, typeMap, visited); err != nil {
			return err
		}
	}
	if s.MapValue != nil {
		if err := indexSchema(s.MapValue, typeMap, visited); err != nil {
			return err
		}
	}
	for _, sub := range s.OneOfSchemas {
		if err := indexSchema(sub, typeMap, visited); err != nil {
			return err
		}
	}
	for _, sub := range s.AnyOfSchemas {
		if err := indexSchema(sub, typeMap, visited); err != nil {
			return err
		}
	}
	for _, sub := range s.AllOfSchemas {
		if err := indexSchema(sub, typeMap, visited); err != nil {
			return err
		}
	}

	return nil
}
