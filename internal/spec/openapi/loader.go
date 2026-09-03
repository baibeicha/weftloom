package openapi

import (
	"context"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/model"
)

// Loader loads OpenAPI specifications.
type Loader struct{}

// Load loads one or more OpenAPI YAML/JSON files or URLs and merges them into a universal model.Spec.
func (l *Loader) Load(paths ...string) (*model.Spec, error) {
	return Load(paths...)
}

// Load loads one or more OpenAPI YAML/JSON files or URLs and merges them into a universal model.Spec.
func Load(paths ...string) (*model.Spec, error) {
	if len(paths) == 0 {
		return nil, errors.NewSpecError("no OpenAPI paths provided", nil)
	}
	if len(paths) == 1 {
		return LoadFile(paths[0])
	}

	mergedSpec := &model.Spec{
		Name:     "Combined OpenAPI Services",
		Services: make([]model.Service, 0),
	}

	for _, p := range paths {
		s, err := LoadFile(p)
		if err != nil {
			return nil, err
		}
		mergedSpec.Services = append(mergedSpec.Services, s.Services...)
	}

	return mergedSpec, nil
}

// LoadFile reads an OpenAPI YAML/JSON file or remote URL and converts it to a universal model.Spec.
func LoadFile(path string) (*model.Spec, error) {
	loader := openapi3.NewLoader()
	loader.IsExternalRefsAllowed = true

	var doc *openapi3.T
	var err error

	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		u, parseErr := url.Parse(path)
		if parseErr != nil {
			return nil, errors.NewSpecError(fmt.Sprintf("invalid OpenAPI URL: %s", path), parseErr)
		}
		doc, err = loader.LoadFromURI(u)
	} else {
		absPath, absErr := filepath.Abs(path)
		if absErr != nil {
			return nil, errors.NewSpecError(fmt.Sprintf("failed to resolve path: %s", path), absErr)
		}
		doc, err = loader.LoadFromFile(absPath)
	}

	if err != nil {
		return nil, errors.NewSpecError("failed to load OpenAPI specification", err)
	}

	if err = doc.Validate(context.Background()); err != nil {
		return nil, errors.NewSpecError("OpenAPI schema validation failed", err)
	}

	spec := &model.Spec{
		Name:     doc.Info.Title,
		Services: []model.Service{},
	}

	if spec.Name == "" {
		spec.Name = "OpenAPI Service"
	}

	svc := model.Service{
		Name:       "DefaultService",
		Operations: make([]model.Operation, 0),
	}

	if doc.Paths != nil {
		for pathKey, pathItem := range doc.Paths.Map() {
			if pathItem == nil {
				continue
			}
			for method, op := range pathItem.Operations() {
				if op == nil {
					continue
				}
				modelOp := model.Operation{
					Name:          op.OperationID,
					Transport:     model.TransportHTTP,
					Tags:          op.Tags,
					RawDescriptor: map[string]string{"path": pathKey, "method": method},
				}
				if modelOp.Name == "" {
					modelOp.Name = method + " " + pathKey
				}

				// Map Input from RequestBody or parameters
				if op.RequestBody != nil && op.RequestBody.Value != nil && op.RequestBody.Value.Content != nil {
					content := op.RequestBody.Value.Content["application/json"]
					if content != nil && content.Schema != nil {
						modelOp.Input = mapSchema(content.Schema.Value)
					}
				}

				// Also map query/header/path parameters if no request body exists
				if modelOp.Input == nil && len(op.Parameters) > 0 {
					paramObj := &model.Schema{
						Type:   model.TypeObject,
						Name:   modelOp.Name + "_Params",
						Fields: make([]model.Field, 0),
					}
					for _, paramRef := range op.Parameters {
						if paramRef.Value != nil {
							param := paramRef.Value
							var fieldSchema *model.Schema
							if param.Schema != nil && param.Schema.Value != nil {
								fieldSchema = mapSchema(param.Schema.Value)
							} else {
								fieldSchema = &model.Schema{Type: model.TypeString}
							}
							paramObj.Fields = append(paramObj.Fields, model.Field{
								Name:        param.Name,
								Schema:      fieldSchema,
								IsOptional:  !param.Required,
								Description: param.Description,
							})
						}
					}
					modelOp.Input = paramObj
				}

				// Map Output (Response 200 or 201)
				var resp *openapi3.ResponseRef
				if op.Responses != nil {
					m := op.Responses.Map()
					if r200, ok := m["200"]; ok {
						resp = r200
					} else if r201, ok := m["201"]; ok {
						resp = r201
					} else if rDefault, ok := m["default"]; ok {
						resp = rDefault
					}
				}
				if resp != nil && resp.Value != nil && resp.Value.Content != nil {
					content := resp.Value.Content["application/json"]
					if content != nil && content.Schema != nil {
						modelOp.Output = mapSchema(content.Schema.Value)
					}
				}

				svc.Operations = append(svc.Operations, modelOp)
			}
		}
	}

	spec.Services = append(spec.Services, svc)
	return spec, nil
}

func mapSchema(os *openapi3.Schema) *model.Schema {
	if os == nil {
		return nil
	}

	s := &model.Schema{
		Description: os.Description,
		Format:      os.Format,
		Nullable:    os.Nullable,
		Default:     os.Default,
	}

	// Polymorphism
	if len(os.OneOf) > 0 {
		for _, sub := range os.OneOf {
			if sub.Value != nil {
				s.OneOfSchemas = append(s.OneOfSchemas, mapSchema(sub.Value))
			}
		}
	}
	if len(os.AnyOf) > 0 {
		for _, sub := range os.AnyOf {
			if sub.Value != nil {
				s.AnyOfSchemas = append(s.AnyOfSchemas, mapSchema(sub.Value))
			}
		}
	}
	if len(os.AllOf) > 0 {
		for _, sub := range os.AllOf {
			if sub.Value != nil {
				s.AllOfSchemas = append(s.AllOfSchemas, mapSchema(sub.Value))
			}
		}
	}

	typ := "object"
	if os.Type != nil {
		if os.Type.Is("string") {
			typ = "string"
		} else if os.Type.Is("integer") {
			typ = "integer"
		} else if os.Type.Is("number") {
			typ = "number"
		} else if os.Type.Is("boolean") {
			typ = "boolean"
		} else if os.Type.Is("array") {
			typ = "array"
		} else if os.Type.Is("object") {
			typ = "object"
		}
	}

	switch typ {
	case "string":
		s.Type = model.TypeString
	case "integer":
		s.Type = model.TypeInteger
	case "number":
		s.Type = model.TypeFloat
	case "boolean":
		s.Type = model.TypeBoolean
	case "array":
		s.Type = model.TypeArray
		if os.Items != nil && os.Items.Value != nil {
			s.Items = mapSchema(os.Items.Value)
		}
	case "object":
		s.Type = model.TypeObject
		for name, propRef := range os.Properties {
			if propRef == nil || propRef.Value == nil {
				continue
			}
			prop := propRef.Value
			field := model.Field{
				Name:        name,
				Schema:      mapSchema(prop),
				IsOptional:  true,
				Description: prop.Description,
				Constraints: mapOpenAPIConstraints(prop),
			}

			for _, req := range os.Required {
				if req == name {
					field.IsOptional = false
					break
				}
			}

			s.Fields = append(s.Fields, field)
		}
	default:
		s.Type = model.TypeString
	}

	return s
}

func mapOpenAPIConstraints(os *openapi3.Schema) *model.Constraints {
	if os == nil {
		return nil
	}
	c := &model.Constraints{}
	hasAny := false

	if os.MinLength > 0 {
		v := int64(os.MinLength)
		c.MinLen = &v
		hasAny = true
	}
	if os.MaxLength != nil {
		v := int64(*os.MaxLength)
		c.MaxLen = &v
		hasAny = true
	}
	if os.Pattern != "" {
		v := os.Pattern
		c.Pattern = &v
		hasAny = true
	}
	if os.Format != "" {
		v := os.Format
		c.Format = &v
		hasAny = true
	}
	if os.Min != nil {
		v := *os.Min
		if os.ExclusiveMin.IsTrue() {
			c.Gt = &v
		} else {
			c.Gte = &v
		}
		hasAny = true
	} else if os.ExclusiveMin.Value != nil {
		v := *os.ExclusiveMin.Value
		c.Gt = &v
		hasAny = true
	}

	if os.Max != nil {
		v := *os.Max
		if os.ExclusiveMax.IsTrue() {
			c.Lt = &v
		} else {
			c.Lte = &v
		}
		hasAny = true
	} else if os.ExclusiveMax.Value != nil {
		v := *os.ExclusiveMax.Value
		c.Lt = &v
		hasAny = true
	}

	if os.MultipleOf != nil {
		v := *os.MultipleOf
		c.MultipleOf = &v
		hasAny = true
	}
	if len(os.Enum) > 0 {
		c.In = os.Enum
		hasAny = true
	}
	if os.MinItems > 0 {
		v := int64(os.MinItems)
		c.MinItems = &v
		hasAny = true
	}
	if os.MaxItems != nil {
		v := int64(*os.MaxItems)
		c.MaxItems = &v
		hasAny = true
	}
	if os.UniqueItems {
		c.Unique = true
		hasAny = true
	}

	if !hasAny {
		return nil
	}
	return c
}
