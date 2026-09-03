package generator

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/lucasjones/reggen"

	"github.com/baibeicha/weftloom/internal/spec/model"
)

const letterBytes = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

// ValueGenerator defines the universal interface for generating values according to schema and constraints.
type ValueGenerator interface {
	Generate(schema *model.Schema, c *model.Constraints) interface{}
}

// SeedableGenerator extends ValueGenerator to allow reproducible pseudo-random generation.
type SeedableGenerator interface {
	ValueGenerator
	SetSeed(seed int64)
}

// Mode represents the test generation strategy (valid, boundary, invalid/fuzzing).
type Mode string

const (
	ModeValid    Mode = "valid"
	ModeBoundary Mode = "boundary"
	ModeInvalid  Mode = "invalid"
)

// Generator produces random or rule-based values adhering to schemas and constraints.
type Generator struct {
	mu       sync.Mutex
	rng      *rand.Rand
	seed     int64
	maxDepth int
	mode     Mode
}

// NewGenerator creates a new generator instance.
func NewGenerator(seed int64) *Generator {
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	return &Generator{
		rng:      rand.New(rand.NewSource(seed)),
		seed:     seed,
		maxDepth: 8,
		mode:     ModeValid,
	}
}

// SetSeed re-seeds the random number generator.
func (g *Generator) SetSeed(seed int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	g.seed = seed
	g.rng = rand.New(rand.NewSource(seed))
}

// SetMode sets the generation mode (valid, boundary, invalid).
func (g *Generator) SetMode(mode Mode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.mode = mode
}

// WithMode returns the generator with the specified mode.
func (g *Generator) WithMode(mode Mode) *Generator {
	g.SetMode(mode)
	return g
}

var (
	defaultGen = NewGenerator(0)
	globalSeed int64
	globalMode Mode = ModeValid
	genPool    = sync.Pool{
		New: func() interface{} {
			return NewGenerator(time.Now().UnixNano())
		},
	}
)

// SetGlobalSeed re-seeds the package-level default generator.
func SetGlobalSeed(seed int64) {
	globalSeed = seed
	defaultGen.SetSeed(seed)
}

// SetGlobalMode sets the package-level default generator mode.
func SetGlobalMode(mode Mode) {
	globalMode = mode
	defaultGen.SetMode(mode)
}

// Generate creates random data matching the schema using the default generator.
func Generate(schema *model.Schema, c *model.Constraints) interface{} {
	if globalSeed != 0 {
		return defaultGen.Generate(schema, c)
	}
	g := genPool.Get().(*Generator)
	g.mode = globalMode
	res := g.generateInternal(schema, c, 0)
	genPool.Put(g)
	return res
}

func (g *Generator) randomBytes(n int) []byte {
	if n <= 0 {
		return []byte{}
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = letterBytes[g.rng.Intn(len(letterBytes))]
	}
	return b
}

func (g *Generator) randomString(n int) string {
	if n <= 0 {
		return ""
	}
	b := g.randomBytes(n)
	return *(*string)(unsafe.Pointer(&b))
}

// Generate implements ValueGenerator interface.
func (g *Generator) Generate(schema *model.Schema, c *model.Constraints) interface{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.generateInternal(schema, c, 0)
}

func (g *Generator) generateInternal(schema *model.Schema, c *model.Constraints, depth int) interface{} {
	if schema == nil || depth > g.maxDepth {
		return nil
	}

	if schema.WellKnown != "" {
		switch schema.WellKnown {
		case "timestamp":
			return time.Now().UTC().Format(time.RFC3339Nano)
		case "duration":
			return fmt.Sprintf("%ds", g.rng.Intn(60)+1)
		case "struct":
			return map[string]interface{}{
				"key_" + g.randomString(4): g.randomString(6),
			}
		case "value":
			return g.randomString(8)
		case "list_value":
			return []interface{}{g.randomString(4), g.rng.Intn(100)}
		case "empty":
			return map[string]interface{}{}
		case "field_mask":
			return "id,name,timestamp"
		case "any":
			return map[string]interface{}{
				"@type": "type.googleapis.com/google.protobuf.StringValue",
				"value": g.randomString(6),
			}
		}
	}

	// Polymorphic schema fallbacks (OpenAPI)
	if len(schema.OneOfSchemas) > 0 {
		choice := schema.OneOfSchemas[g.rng.Intn(len(schema.OneOfSchemas))]
		return g.generateInternal(choice, c, depth+1)
	}
	if len(schema.AnyOfSchemas) > 0 {
		choice := schema.AnyOfSchemas[g.rng.Intn(len(schema.AnyOfSchemas))]
		return g.generateInternal(choice, c, depth+1)
	}

	switch schema.Type {
	case model.TypeString:
		return g.generateString(schema, c)

	case model.TypeInteger:
		return g.generateInteger(schema, c)

	case model.TypeFloat:
		return g.generateFloat(schema, c)

	case model.TypeBoolean:
		if g.mode == ModeBoundary {
			return false
		}
		return g.rng.Intn(2) == 1

	case model.TypeBytes:
		if g.mode == ModeBoundary {
			return []byte{}
		}
		if g.mode == ModeInvalid && c != nil && c.MaxLen != nil {
			return g.randomBytes(int(*c.MaxLen) + 20)
		}
		return g.randomBytes(12)

	case model.TypeEnum:
		return g.generateEnum(schema, c)

	case model.TypeArray:
		return g.generateArray(schema, c, depth)

	case model.TypeMap:
		return g.generateMap(schema, c, depth)

	case model.TypeObject:
		return g.generateObject(schema, c, depth)

	default:
		return g.randomString(8)
	}
}

func (g *Generator) generateString(schema *model.Schema, c *model.Constraints) string {
	// Mode Invalid handling (Fuzzing)
	if g.mode == ModeInvalid {
		if c != nil && c.Format != nil {
			return "invalid-format-payload-!@#$%"
		}
		if c != nil && c.MaxLen != nil {
			return g.randomString(int(*c.MaxLen) + 30)
		}
		if c != nil && c.Pattern != nil {
			return "!!!__INVALID_REGEX_STRING__!!!"
		}
	}

	// Check `In` constraint
	if c != nil && len(c.In) > 0 {
		choice := c.In[g.rng.Intn(len(c.In))]
		return fmt.Sprintf("%v", choice)
	}

	// Format constraint
	if c != nil && c.Format != nil {
		switch *c.Format {
		case model.FormatEmail:
			return fmt.Sprintf("user_%s@example.com", g.randomString(6))
		case model.FormatUUID:
			return uuid.NewString()
		case model.FormatURI:
			return fmt.Sprintf("https://example.com/api/v1/%s", g.randomString(6))
		case model.FormatHostname:
			return fmt.Sprintf("host-%s.example.com", g.randomString(5))
		case model.FormatIPv4, model.FormatIP:
			return fmt.Sprintf("192.168.%d.%d", g.rng.Intn(254)+1, g.rng.Intn(254)+1)
		case model.FormatIPv6:
			return fmt.Sprintf("2001:db8::%x", g.rng.Intn(65535))
		case model.FormatDate:
			return time.Now().UTC().Format("2006-01-02")
		case model.FormatTime:
			return time.Now().UTC().Format("15:04:05Z07:00")
		case model.FormatDateTime:
			return time.Now().UTC().Format(time.RFC3339)
		}
	}

	// Pattern constraint (regex)
	if c != nil && c.Pattern != nil && *c.Pattern != "" {
		str, err := reggen.Generate(*c.Pattern, 16)
		if err == nil && len(str) > 0 {
			return str
		}
	}

	minLen, maxLen := 6, 12
	if c != nil {
		if c.Len != nil {
			minLen = int(*c.Len)
			maxLen = minLen
		} else {
			if c.MinLen != nil {
				minLen = int(*c.MinLen)
				if maxLen < minLen {
					maxLen = minLen + 6
				}
			}
			if c.MaxLen != nil {
				maxLen = int(*c.MaxLen)
				if minLen > maxLen {
					minLen = maxLen
				}
			}
		}
	}

	length := minLen
	if g.mode == ModeBoundary {
		if g.rng.Intn(2) == 0 {
			length = minLen
		} else {
			length = maxLen
		}
	} else if maxLen > minLen {
		length = minLen + g.rng.Intn(maxLen-minLen+1)
	}

	raw := g.randomString(length)

	if c != nil {
		if c.Prefix != nil {
			raw = *c.Prefix + raw
		}
		if c.Suffix != nil {
			raw = raw + *c.Suffix
		}
		if c.Contains != nil && len(raw) >= len(*c.Contains) {
			raw = (*c.Contains) + raw[len(*c.Contains):]
		}
	}

	return raw
}

func (g *Generator) generateInteger(schema *model.Schema, c *model.Constraints) int64 {
	// Mode Invalid handling
	if g.mode == ModeInvalid && c != nil {
		if c.Lt != nil || c.Lte != nil {
			upper := int64(100)
			if c.Lt != nil {
				upper = int64(*c.Lt)
			} else {
				upper = int64(*c.Lte)
			}
			return upper + 9999
		}
		if c.Gt != nil || c.Gte != nil {
			lower := int64(0)
			if c.Gt != nil {
				lower = int64(*c.Gt)
			} else {
				lower = int64(*c.Gte)
			}
			return lower - 9999
		}
	}

	if c != nil && len(c.In) > 0 {
		choice := c.In[g.rng.Intn(len(c.In))]
		if i, ok := choice.(int64); ok {
			return i
		}
		if i, ok := choice.(int); ok {
			return int64(i)
		}
	}

	minVal := int64(1)
	maxVal := int64(100)

	if c != nil {
		if c.Gt != nil {
			minVal = int64(*c.Gt) + 1
		} else if c.Gte != nil {
			minVal = int64(*c.Gte)
		}
		if c.Lt != nil {
			maxVal = int64(*c.Lt) - 1
		} else if c.Lte != nil {
			maxVal = int64(*c.Lte)
		}
		if minVal > maxVal {
			maxVal = minVal + 100
		}
	}

	if g.mode == ModeBoundary {
		if g.rng.Intn(2) == 0 {
			return minVal
		}
		return maxVal
	}

	span := maxVal - minVal + 1
	if span <= 0 {
		span = 1
	}
	res := minVal + g.rng.Int63n(span)

	if c != nil && c.MultipleOf != nil && *c.MultipleOf > 0 {
		m := int64(*c.MultipleOf)
		res = (res / m) * m
		if res < minVal {
			res += m
		}
	}

	return res
}

func (g *Generator) generateFloat(schema *model.Schema, c *model.Constraints) float64 {
	if g.mode == ModeInvalid && c != nil {
		if c.Lt != nil || c.Lte != nil {
			upper := 100.0
			if c.Lt != nil {
				upper = *c.Lt
			} else {
				upper = *c.Lte
			}
			return upper + 9999.0
		}
	}

	minVal := 0.0
	maxVal := 100.0

	if c != nil {
		if c.Gt != nil {
			minVal = *c.Gt + 0.01
		} else if c.Gte != nil {
			minVal = *c.Gte
		}
		if c.Lt != nil {
			maxVal = *c.Lt - 0.01
		} else if c.Lte != nil {
			maxVal = *c.Lte
		}
		if minVal > maxVal {
			maxVal = minVal + 100.0
		}
	}

	if g.mode == ModeBoundary {
		if g.rng.Intn(2) == 0 {
			return minVal
		}
		return maxVal
	}

	return minVal + g.rng.Float64()*(maxVal-minVal)
}

func (g *Generator) generateEnum(schema *model.Schema, c *model.Constraints) string {
	if len(schema.EnumValues) == 0 {
		return ""
	}
	if c != nil && len(c.In) > 0 {
		choice := c.In[g.rng.Intn(len(c.In))]
		return fmt.Sprintf("%v", choice)
	}

	if g.mode == ModeInvalid {
		return "INVALID_ENUM_UNRECOGNIZED_VALUE"
	}

	idx := 0
	if len(schema.EnumValues) > 1 {
		// Prefer skipping UNSPECIFIED/0 index in proto
		idx = g.rng.Intn(len(schema.EnumValues)-1) + 1
	}
	return schema.EnumValues[idx]
}

func (g *Generator) generateArray(schema *model.Schema, c *model.Constraints, depth int) []interface{} {
	count := 2
	if c != nil {
		if c.MinItems != nil {
			count = int(*c.MinItems)
		}
		if c.MaxItems != nil && int(*c.MaxItems) < count {
			count = int(*c.MaxItems)
		}
	}

	if g.mode == ModeBoundary {
		if c != nil && c.MaxItems != nil && g.rng.Intn(2) == 0 {
			count = int(*c.MaxItems)
		} else if c != nil && c.MinItems != nil {
			count = int(*c.MinItems)
		} else {
			count = 0
		}
	} else if g.mode == ModeInvalid && c != nil && c.MaxItems != nil {
		count = int(*c.MaxItems) + 10
	}

	if count < 0 {
		count = 0
	}

	arr := make([]interface{}, count)
	itemConstraints := c
	if c != nil && c.ItemConstraints != nil {
		itemConstraints = c.ItemConstraints
	}

	for i := 0; i < count; i++ {
		arr[i] = g.generateInternal(schema.Items, itemConstraints, depth+1)
	}
	return arr
}

func (g *Generator) generateMap(schema *model.Schema, c *model.Constraints, depth int) map[string]interface{} {
	count := 2
	if c != nil && c.MinPairs != nil {
		count = int(*c.MinPairs)
	}
	if count <= 0 {
		count = 1
	}

	if g.mode == ModeBoundary && c != nil && c.MinPairs != nil {
		count = int(*c.MinPairs)
	}

	m := make(map[string]interface{})
	keySchema := schema.MapKey
	if keySchema == nil {
		keySchema = &model.Schema{Type: model.TypeString}
	}
	valSchema := schema.MapValue
	if valSchema == nil {
		valSchema = &model.Schema{Type: model.TypeString}
	}

	for i := 0; i < count; i++ {
		k := fmt.Sprintf("%v", g.generateInternal(keySchema, nil, depth+1))
		v := g.generateInternal(valSchema, nil, depth+1)
		m[k] = v
	}
	return m
}

func (g *Generator) generateObject(schema *model.Schema, c *model.Constraints, depth int) map[string]interface{} {
	obj := make(map[string]interface{})

	oneOfMap := make(map[string][]model.Field)
	var regularFields []model.Field

	for _, field := range schema.Fields {
		if field.OneOfName != "" {
			oneOfMap[field.OneOfName] = append(oneOfMap[field.OneOfName], field)
		} else {
			regularFields = append(regularFields, field)
		}
	}

	for _, field := range regularFields {
		if field.IsRepeated {
			count := g.rng.Intn(2) + 1
			if field.Constraints != nil && field.Constraints.MinItems != nil {
				count = int(*field.Constraints.MinItems)
			}
			arr := make([]interface{}, count)
			for i := 0; i < count; i++ {
				arr[i] = g.generateInternal(field.Schema, field.Constraints, depth+1)
			}
			obj[field.Name] = arr
		} else {
			val := g.generateInternal(field.Schema, field.Constraints, depth+1)
			if val != nil {
				obj[field.Name] = val
			}
		}
	}

	for _, group := range oneOfMap {
		if len(group) > 0 {
			picked := group[g.rng.Intn(len(group))]
			val := g.generateInternal(picked.Schema, picked.Constraints, depth+1)
			if val != nil {
				obj[picked.Name] = val
			}
		}
	}

	return obj
}
