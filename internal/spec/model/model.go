package model

import "time"

// Spec represents a parsed and normalized API specification.
type Spec struct {
	Name     string    `json:"name"`
	Services []Service `json:"services"`
}

// Service represents a logical group of operations.
type Service struct {
	Name       string      `json:"name"`
	Operations []Operation `json:"operations"`
}

// TransportType defines the protocol used.
type TransportType string

const (
	TransportGRPC TransportType = "grpc"
	TransportHTTP TransportType = "http"
	TransportWS   TransportType = "ws"
)

// StreamingKind defines the type of streaming.
type StreamingKind int

const (
	StreamingNone StreamingKind = iota
	StreamingClient
	StreamingServer
	StreamingBidi
)

func (s StreamingKind) String() string {
	switch s {
	case StreamingClient:
		return "client_streaming"
	case StreamingServer:
		return "server_streaming"
	case StreamingBidi:
		return "bidi_streaming"
	default:
		return "unary"
	}
}

// Operation represents a single RPC method, HTTP endpoint, or WS channel.
type Operation struct {
	Name              string        `json:"name"`
	Transport         TransportType `json:"transport"`
	Streaming         StreamingKind `json:"streaming"`
	Input             *Schema       `json:"input,omitempty"`
	Output            *Schema       `json:"output,omitempty"`
	Tags              []string      `json:"tags,omitempty"`
	DefaultTimeout    time.Duration `json:"default_timeout,omitempty"`
	Idempotent        bool          `json:"idempotent,omitempty"`
	SupportedProfiles []string      `json:"supported_profiles,omitempty"`

	// RawDescriptor stores the underlying protocol-specific descriptor.
	// For gRPC, this is protoreflect.MethodDescriptor.
	// For HTTP, this is map[string]string with route info.
	// For WebSocket, this is *ws.Config.
	RawDescriptor interface{} `json:"-"`
}

// Type specifies the abstract data type.
type Type string

const (
	TypeString  Type = "string"
	TypeInteger Type = "integer"
	TypeFloat   Type = "float"
	TypeBoolean Type = "boolean"
	TypeBytes   Type = "bytes"
	TypeObject  Type = "object"
	TypeArray   Type = "array"
	TypeEnum    Type = "enum"
	TypeMap     Type = "map"
)

// Format constants for string validation
const (
	FormatEmail    = "email"
	FormatUUID     = "uuid"
	FormatURI      = "uri"
	FormatHostname = "hostname"
	FormatIPv4     = "ipv4"
	FormatIPv6     = "ipv6"
	FormatIP       = "ip"
	FormatDate     = "date"
	FormatTime     = "time"
	FormatDateTime = "date-time"
)

// Constraints represent validation and business rules applied to fields and types.
type Constraints struct {
	// String constraints
	MinLen      *int64   `json:"min_len,omitempty"`
	MaxLen      *int64   `json:"max_len,omitempty"`
	Len         *int64   `json:"len,omitempty"`
	Pattern     *string  `json:"pattern,omitempty"`
	Prefix      *string  `json:"prefix,omitempty"`
	Suffix      *string  `json:"suffix,omitempty"`
	Contains    *string  `json:"contains,omitempty"`
	NotContains *string  `json:"not_contains,omitempty"`
	Format      *string  `json:"format,omitempty"`

	// Numeric constraints
	Gt         *float64 `json:"gt,omitempty"`
	Gte        *float64 `json:"gte,omitempty"`
	Lt         *float64 `json:"lt,omitempty"`
	Lte        *float64 `json:"lte,omitempty"`
	MultipleOf *float64 `json:"multiple_of,omitempty"`

	// Enum & Value membership
	In    []interface{} `json:"in,omitempty"`
	NotIn []interface{} `json:"not_in,omitempty"`

	// Array / List constraints
	MinItems        *int64       `json:"min_items,omitempty"`
	MaxItems        *int64       `json:"max_items,omitempty"`
	Unique          bool         `json:"unique,omitempty"`
	ItemConstraints *Constraints `json:"item_constraints,omitempty"`

	// Map constraints
	MinPairs         *int64       `json:"min_pairs,omitempty"`
	MaxPairs         *int64       `json:"max_pairs,omitempty"`
	KeyConstraints   *Constraints `json:"key_constraints,omitempty"`
	ValueConstraints *Constraints `json:"value_constraints,omitempty"`
}

// Field represents a field in an object schema.
type Field struct {
	Name         string                 `json:"name"`
	OriginalName string                 `json:"original_name,omitempty"`
	Schema       *Schema                `json:"schema,omitempty"`
	IsOptional   bool                   `json:"is_optional,omitempty"`
	IsRepeated   bool                   `json:"is_repeated,omitempty"`
	Constraints  *Constraints           `json:"constraints,omitempty"`
	OneOfName    string                 `json:"one_of_name,omitempty"`
	DefaultValue interface{}            `json:"default_value,omitempty"`
	Description  string                 `json:"description,omitempty"`
	Examples     []interface{}          `json:"examples,omitempty"`
	Deprecated   bool                   `json:"deprecated,omitempty"`
	CustomAttrs  map[string]string      `json:"custom_attrs,omitempty"`
}

// Schema represents a format-agnostic data structure definition.
type Schema struct {
	Type Type `json:"type"`

	// Original name of the message/type if it was a named object.
	Name string `json:"name,omitempty"`

	// WellKnown stores the name of a well-known type (e.g. google.protobuf.Timestamp)
	WellKnown string `json:"well_known,omitempty"`

	// For TypeObject
	Fields []Field `json:"fields,omitempty"`

	// For TypeArray
	Items *Schema `json:"items,omitempty"`

	// For TypeEnum
	EnumValues []string `json:"enum_values,omitempty"`

	// For TypeMap
	MapKey   *Schema `json:"map_key,omitempty"`
	MapValue *Schema `json:"map_value,omitempty"`

	// Polymorphic schemas (OpenAPI allOf, anyOf, oneOf)
	OneOfSchemas []*Schema `json:"one_of_schemas,omitempty"`
	AnyOfSchemas []*Schema `json:"any_of_schemas,omitempty"`
	AllOfSchemas []*Schema `json:"all_of_schemas,omitempty"`

	Nullable    bool          `json:"nullable,omitempty"`
	Default     interface{}   `json:"default,omitempty"`
	Description string        `json:"description,omitempty"`
	Examples    []interface{} `json:"examples,omitempty"`
	Deprecated  bool          `json:"deprecated,omitempty"`
	Format      string        `json:"format,omitempty"`
}
