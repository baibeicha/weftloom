package generator

import (
	"reflect"
	"strings"
	"testing"

	"github.com/baibeicha/weftloom/internal/spec/model"
)

func TestDeterministicSeed(t *testing.T) {
	schema := &model.Schema{
		Type: model.TypeObject,
		Fields: []model.Field{
			{Name: "id", Schema: &model.Schema{Type: model.TypeString}},
			{Name: "count", Schema: &model.Schema{Type: model.TypeInteger}},
			{Name: "ratio", Schema: &model.Schema{Type: model.TypeFloat}},
		},
	}

	gen1 := NewGenerator(12345)
	gen2 := NewGenerator(12345)

	res1 := gen1.Generate(schema, nil)
	res2 := gen2.Generate(schema, nil)

	if !reflect.DeepEqual(res1, res2) {
		t.Fatalf("Expected deterministic generation with same seed, got:\n%+v\nvs\n%+v", res1, res2)
	}
}

func TestRegexAndFormatConstraints(t *testing.T) {
	pattern := `^[A-Z]{3}-[0-9]{4}$`
	schema := &model.Schema{Type: model.TypeString}
	c := &model.Constraints{Pattern: &pattern}

	gen := NewGenerator(42)
	val := gen.Generate(schema, c).(string)

	if len(val) != 8 || val[3] != '-' {
		t.Errorf("Expected regex matching pattern ^[A-Z]{3}-[0-9]{4}$, got: %s", val)
	}

	emailFormat := model.FormatEmail
	cEmail := &model.Constraints{Format: &emailFormat}
	valEmail := gen.Generate(schema, cEmail).(string)
	if !strings.Contains(valEmail, "@") {
		t.Errorf("Expected email format, got: %s", valEmail)
	}
}

func TestIntegerBounds(t *testing.T) {
	schema := &model.Schema{Type: model.TypeInteger}
	gte := 10.0
	lte := 20.0
	c := &model.Constraints{Gte: &gte, Lte: &lte}

	gen := NewGenerator(99)
	for i := 0; i < 100; i++ {
		val := gen.Generate(schema, c).(int64)
		if val < 10 || val > 20 {
			t.Fatalf("Value out of bounds [10, 20]: %d", val)
		}
	}
}
