package proto

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/bufbuild/protocompile"
	"github.com/charlievieth/fastwalk"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/pkg/extproto"
)

// LocalFileResolver resolves proto files directly or from search import paths.
type LocalFileResolver struct {
	ImportPaths []string
}

func (r LocalFileResolver) FindFileByPath(path string) (protocompile.SearchResult, error) {
	// Check direct path
	if f, err := os.Open(path); err == nil {
		return protocompile.SearchResult{Source: f}, nil
	}
	// Check relative to each import path
	for _, dir := range r.ImportPaths {
		target := filepath.Join(dir, path)
		if f, err := os.Open(target); err == nil {
			return protocompile.SearchResult{Source: f}, nil
		}
	}
	return protocompile.SearchResult{}, os.ErrNotExist
}

// Loader loads gRPC protobuf specifications.
type Loader struct{}

// Load reads multiple .proto files or directories, compiles them, and converts them to a universal model.Spec.
func (l *Loader) Load(paths ...string) (*model.Spec, error) {
	return LoadFiles(paths)
}

// Load is a top-level convenience function for loading proto specs with variadic paths.
func Load(paths ...string) (*model.Spec, error) {
	return LoadFiles(paths)
}

// LoadFile is a convenience wrapper for loading a single file or directory.
func LoadFile(path string) (*model.Spec, error) {
	return LoadFiles([]string{path})
}

// LoadFiles reads multiple .proto files or directories, compiles them, and converts them to a universal model.Spec.
func LoadFiles(paths []string) (*model.Spec, error) {
	if len(paths) == 0 {
		return nil, errors.NewSpecError("no proto files provided", nil)
	}

	var protoFiles []string
	importDirs := make(map[string]bool)
	importDirs["."] = true

	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			return nil, errors.NewSpecError(fmt.Sprintf("failed to stat path: %s", p), err)
		}

		if info.IsDir() {
			importDirs[p] = true
			err = fastwalk.Walk(nil, p, func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if !d.IsDir() && strings.HasSuffix(strings.ToLower(d.Name()), ".proto") {
					protoFiles = append(protoFiles, path)
					importDirs[filepath.Dir(path)] = true
				}
				return nil
			})
			if err != nil {
				return nil, errors.NewSpecError(fmt.Sprintf("failed to walk proto directory: %s", p), err)
			}
		} else {
			protoFiles = append(protoFiles, p)
			importDirs[filepath.Dir(p)] = true
		}
	}

	if len(protoFiles) == 0 {
		return nil, errors.NewSpecError("no .proto files found in provided paths", nil)
	}

	var importPathsList []string
	for dir := range importDirs {
		importPathsList = append(importPathsList, dir)
	}

	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(
			&protocompile.CompositeResolver{
				LocalFileResolver{ImportPaths: importPathsList},
				extproto.Resolver{},
			},
		),
	}

	files, err := compiler.Compile(context.Background(), protoFiles...)
	if err != nil {
		return nil, errors.NewSpecError("compile proto files", err)
	}

	spec := &model.Spec{
		Name:     string(files[0].Package()),
		Services: make([]model.Service, 0),
	}

	visitedMessages := make(map[protoreflect.FullName]*model.Schema)

	for _, file := range files {
		services := file.Services()
		for i := 0; i < services.Len(); i++ {
			svc := services.Get(i)
			modelSvc := model.Service{
				Name:       string(svc.Name()),
				Operations: make([]model.Operation, 0, svc.Methods().Len()),
			}

			for j := 0; j < svc.Methods().Len(); j++ {
				method := svc.Methods().Get(j)

				streamKind := model.StreamingNone
				if method.IsStreamingClient() && method.IsStreamingServer() {
					streamKind = model.StreamingBidi
				} else if method.IsStreamingClient() {
					streamKind = model.StreamingClient
				} else if method.IsStreamingServer() {
					streamKind = model.StreamingServer
				}

				op := model.Operation{
					Name:          string(method.Name()),
					Transport:     model.TransportGRPC,
					Streaming:     streamKind,
					Input:         mapMessageToSchema(method.Input(), visitedMessages),
					Output:        mapMessageToSchema(method.Output(), visitedMessages),
					RawDescriptor: method,
				}
				modelSvc.Operations = append(modelSvc.Operations, op)
			}
			spec.Services = append(spec.Services, modelSvc)
		}
	}

	return spec, nil
}

func mapMessageToSchema(msgDesc protoreflect.MessageDescriptor, visited map[protoreflect.FullName]*model.Schema) *model.Schema {
	if msgDesc == nil {
		return nil
	}

	fullName := msgDesc.FullName()
	if cached, ok := visited[fullName]; ok {
		return &model.Schema{
			Type:      model.TypeObject,
			Name:      string(fullName),
			WellKnown: cached.WellKnown,
		}
	}

	schema := &model.Schema{
		Type:   model.TypeObject,
		Name:   string(fullName),
		Fields: make([]model.Field, 0, msgDesc.Fields().Len()),
	}

	visited[fullName] = schema

	fields := msgDesc.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		oneofName := ""
		if o := fd.ContainingOneof(); o != nil && !o.IsSynthetic() {
			oneofName = string(o.Name())
		}
		field := model.Field{
			Name:         string(fd.Name()),
			OriginalName: string(fd.JSONName()),
			IsOptional:   fd.HasOptionalKeyword() || fd.Kind() == protoreflect.MessageKind,
			IsRepeated:   fd.IsList(),
			Schema:       mapFieldToSchema(fd, visited),
			Constraints:  mapFieldToConstraints(fd),
			OneOfName:    oneofName,
		}
		schema.Fields = append(schema.Fields, field)
	}

	return schema
}

func mapFieldToConstraints(fd protoreflect.FieldDescriptor) *model.Constraints {
	opts := fd.Options()
	var constraints *model.Constraints

	opts.ProtoReflect().Range(func(ext protoreflect.FieldDescriptor, val protoreflect.Value) bool {
		fullName := string(ext.FullName())
		if fullName == "buf.validate.field" || fullName == "validate.rules" {
			constraints = parseBufValidateField(val.Message())
		}
		return true
	})

	return constraints
}

func getField(msg protoreflect.Message, name protoreflect.Name) protoreflect.Value {
	if msg == nil {
		return protoreflect.Value{}
	}
	fd := msg.Descriptor().Fields().ByName(name)
	if fd != nil && msg.Has(fd) {
		return msg.Get(fd)
	}
	return protoreflect.Value{}
}

func parseBufValidateField(msg protoreflect.Message) *model.Constraints {
	c := &model.Constraints{}
	hasAny := false

	// string rules
	if strVal := getField(msg, "string"); strVal.IsValid() {
		strRules := strVal.Message()
		if v := getField(strRules, "min_len"); v.IsValid() {
			val := int64(v.Uint())
			c.MinLen = &val
			hasAny = true
		}
		if v := getField(strRules, "max_len"); v.IsValid() {
			val := int64(v.Uint())
			c.MaxLen = &val
			hasAny = true
		}
		if v := getField(strRules, "len"); v.IsValid() {
			val := int64(v.Uint())
			c.Len = &val
			hasAny = true
		}
		if v := getField(strRules, "pattern"); v.IsValid() {
			val := v.String()
			c.Pattern = &val
			hasAny = true
		}
		if v := getField(strRules, "prefix"); v.IsValid() {
			val := v.String()
			c.Prefix = &val
			hasAny = true
		}
		if v := getField(strRules, "suffix"); v.IsValid() {
			val := v.String()
			c.Suffix = &val
			hasAny = true
		}
		if v := getField(strRules, "contains"); v.IsValid() {
			val := v.String()
			c.Contains = &val
			hasAny = true
		}
		if v := getField(strRules, "not_contains"); v.IsValid() {
			val := v.String()
			c.NotContains = &val
			hasAny = true
		}
		if v := getField(strRules, "email"); v.IsValid() && v.Bool() {
			format := model.FormatEmail
			c.Format = &format
			hasAny = true
		}
		if v := getField(strRules, "uuid"); v.IsValid() && v.Bool() {
			format := model.FormatUUID
			c.Format = &format
			hasAny = true
		}
		if v := getField(strRules, "uri"); v.IsValid() && v.Bool() {
			format := model.FormatURI
			c.Format = &format
			hasAny = true
		}
		if v := getField(strRules, "hostname"); v.IsValid() && v.Bool() {
			format := model.FormatHostname
			c.Format = &format
			hasAny = true
		}
		if v := getField(strRules, "ip"); v.IsValid() && v.Bool() {
			format := model.FormatIP
			c.Format = &format
			hasAny = true
		}
		if v := getField(strRules, "ipv4"); v.IsValid() && v.Bool() {
			format := model.FormatIPv4
			c.Format = &format
			hasAny = true
		}
		if v := getField(strRules, "ipv6"); v.IsValid() && v.Bool() {
			format := model.FormatIPv6
			c.Format = &format
			hasAny = true
		}
	}

	// number rules
	numericFields := []protoreflect.Name{
		"int32", "int64", "uint32", "uint64", "sint32", "sint64",
		"fixed32", "fixed64", "sfixed32", "sfixed64", "float", "double",
	}

	for _, numName := range numericFields {
		if numVal := getField(msg, numName); numVal.IsValid() {
			numRules := numVal.Message()
			if v := getField(numRules, "gt"); v.IsValid() {
				val := toFloat64(v)
				c.Gt = &val
				hasAny = true
			}
			if v := getField(numRules, "gte"); v.IsValid() {
				val := toFloat64(v)
				c.Gte = &val
				hasAny = true
			}
			if v := getField(numRules, "lt"); v.IsValid() {
				val := toFloat64(v)
				c.Lt = &val
				hasAny = true
			}
			if v := getField(numRules, "lte"); v.IsValid() {
				val := toFloat64(v)
				c.Lte = &val
				hasAny = true
			}
		}
	}

	// repeated rules
	if repVal := getField(msg, "repeated"); repVal.IsValid() {
		repRules := repVal.Message()
		if v := getField(repRules, "min_items"); v.IsValid() {
			val := int64(v.Uint())
			c.MinItems = &val
			hasAny = true
		}
		if v := getField(repRules, "max_items"); v.IsValid() {
			val := int64(v.Uint())
			c.MaxItems = &val
			hasAny = true
		}
		if v := getField(repRules, "unique"); v.IsValid() && v.Bool() {
			c.Unique = true
			hasAny = true
		}
	}

	// map rules
	if mapVal := getField(msg, "map"); mapVal.IsValid() {
		mapRules := mapVal.Message()
		if v := getField(mapRules, "min_pairs"); v.IsValid() {
			val := int64(v.Uint())
			c.MinPairs = &val
			hasAny = true
		}
		if v := getField(mapRules, "max_pairs"); v.IsValid() {
			val := int64(v.Uint())
			c.MaxPairs = &val
			hasAny = true
		}
	}

	if !hasAny {
		return nil
	}
	return c
}

func toFloat64(v protoreflect.Value) float64 {
	switch val := v.Interface().(type) {
	case int32:
		return float64(val)
	case int64:
		return float64(val)
	case uint32:
		return float64(val)
	case uint64:
		return float64(val)
	case float32:
		return float64(val)
	case float64:
		return val
	default:
		return 0
	}
}

func mapFieldToSchema(fd protoreflect.FieldDescriptor, visited map[protoreflect.FullName]*model.Schema) *model.Schema {
	if fd.IsMap() {
		return &model.Schema{
			Type:     model.TypeMap,
			MapKey:   mapFieldToSchema(fd.MapKey(), visited),
			MapValue: mapFieldToSchema(fd.MapValue(), visited),
		}
	}

	switch fd.Kind() {
	case protoreflect.StringKind:
		return &model.Schema{Type: model.TypeString}
	case protoreflect.BoolKind:
		return &model.Schema{Type: model.TypeBoolean}
	case protoreflect.Int32Kind, protoreflect.Int64Kind,
		protoreflect.Uint32Kind, protoreflect.Uint64Kind,
		protoreflect.Sint32Kind, protoreflect.Sint64Kind,
		protoreflect.Fixed32Kind, protoreflect.Fixed64Kind,
		protoreflect.Sfixed32Kind, protoreflect.Sfixed64Kind:
		return &model.Schema{Type: model.TypeInteger}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return &model.Schema{Type: model.TypeFloat}
	case protoreflect.BytesKind:
		return &model.Schema{Type: model.TypeBytes}
	case protoreflect.EnumKind:
		enumDesc := fd.Enum()
		values := make([]string, 0, enumDesc.Values().Len())
		for i := 0; i < enumDesc.Values().Len(); i++ {
			values = append(values, string(enumDesc.Values().Get(i).Name()))
		}
		return &model.Schema{Type: model.TypeEnum, EnumValues: values}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		msg := fd.Message()
		fullName := string(msg.FullName())

		switch fullName {
		case "google.protobuf.Timestamp":
			return &model.Schema{Type: model.TypeString, WellKnown: "timestamp"}
		case "google.protobuf.Duration":
			return &model.Schema{Type: model.TypeString, WellKnown: "duration"}
		case "google.protobuf.Struct":
			return &model.Schema{Type: model.TypeObject, WellKnown: "struct"}
		case "google.protobuf.Value":
			return &model.Schema{Type: model.TypeString, WellKnown: "value"}
		case "google.protobuf.ListValue":
			return &model.Schema{Type: model.TypeArray, WellKnown: "list_value"}
		case "google.protobuf.Any":
			return &model.Schema{Type: model.TypeObject, WellKnown: "any"}
		case "google.protobuf.Empty":
			return &model.Schema{Type: model.TypeObject, WellKnown: "empty"}
		case "google.protobuf.FieldMask":
			return &model.Schema{Type: model.TypeString, WellKnown: "field_mask"}
		case "google.protobuf.StringValue":
			return &model.Schema{Type: model.TypeString, WellKnown: "string_value"}
		case "google.protobuf.Int32Value", "google.protobuf.UInt32Value", "google.protobuf.Int64Value", "google.protobuf.UInt64Value":
			return &model.Schema{Type: model.TypeInteger, WellKnown: "int_value"}
		case "google.protobuf.BoolValue":
			return &model.Schema{Type: model.TypeBoolean, WellKnown: "bool_value"}
		case "google.protobuf.FloatValue", "google.protobuf.DoubleValue":
			return &model.Schema{Type: model.TypeFloat, WellKnown: "float_value"}
		case "google.protobuf.BytesValue":
			return &model.Schema{Type: model.TypeBytes, WellKnown: "bytes_value"}
		}

		return mapMessageToSchema(msg, visited)
	default:
		return &model.Schema{Type: model.TypeString}
	}
}
