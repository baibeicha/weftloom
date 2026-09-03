package generator_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/pkg/generator"
)

func TestDataSourceGenerator_CSV(t *testing.T) {
	tempDir := t.TempDir()
	csvPath := filepath.Join(tempDir, "test.csv")

	csvData := `id,name,count,active
101,Alice,5,true
102,Bob,10,false
`
	if err := os.WriteFile(csvPath, []byte(csvData), 0644); err != nil {
		t.Fatalf("write csv: %v", err)
	}

	ds, err := generator.LoadDataSourceFromCSV(csvPath, nil)
	if err != nil {
		t.Fatalf("load csv data source: %v", err)
	}

	schema := &model.Schema{
		Type: model.TypeObject,
		Fields: []model.Field{
			{Name: "id", Schema: &model.Schema{Type: model.TypeInteger}},
			{Name: "name", Schema: &model.Schema{Type: model.TypeString}},
			{Name: "count", Schema: &model.Schema{Type: model.TypeInteger}},
		},
	}

	res1 := ds.Generate(schema, nil).(map[string]interface{})
	if res1["id"] != int64(101) || res1["name"] != "Alice" {
		t.Errorf("unexpected record 1: %+v", res1)
	}

	res2 := ds.Generate(schema, nil).(map[string]interface{})
	if res2["id"] != int64(102) || res2["name"] != "Bob" {
		t.Errorf("unexpected record 2: %+v", res2)
	}

	// Should wrap around to 101
	res3 := ds.Generate(schema, nil).(map[string]interface{})
	if res3["id"] != int64(101) {
		t.Errorf("unexpected record 3 wrap around: %+v", res3)
	}
}

func TestDataSourceGenerator_JSON(t *testing.T) {
	tempDir := t.TempDir()
	jsonPath := filepath.Join(tempDir, "test.json")

	jsonData := `[
  {"id": 1, "email": "test1@example.com"},
  {"id": 2, "email": "test2@example.com"}
]`
	if err := os.WriteFile(jsonPath, []byte(jsonData), 0644); err != nil {
		t.Fatalf("write json: %v", err)
	}

	ds, err := generator.LoadDataSourceFromJSON(jsonPath, nil)
	if err != nil {
		t.Fatalf("load json data source: %v", err)
	}

	schema := &model.Schema{
		Type: model.TypeObject,
		Fields: []model.Field{
			{Name: "id", Schema: &model.Schema{Type: model.TypeInteger}},
			{Name: "email", Schema: &model.Schema{Type: model.TypeString}},
		},
	}

	res1 := ds.Generate(schema, nil).(map[string]interface{})
	if res1["email"] != "test1@example.com" {
		t.Errorf("unexpected json record 1: %+v", res1)
	}
}

func TestGeneratorModes(t *testing.T) {
	gen := generator.NewGenerator(42)

	maxLen := int64(10)
	constraints := &model.Constraints{
		MaxLen: &maxLen,
	}
	schema := &model.Schema{Type: model.TypeString}

	// Valid mode
	gen.SetMode(generator.ModeValid)
	val := gen.Generate(schema, constraints).(string)
	if int64(len(val)) > maxLen {
		t.Errorf("expected len <= %d in valid mode, got %d", maxLen, len(val))
	}

	// Invalid mode (fuzzing)
	gen.SetMode(generator.ModeInvalid)
	invVal := gen.Generate(schema, constraints).(string)
	if int64(len(invVal)) <= maxLen {
		t.Errorf("expected len > %d in invalid mode, got %d", maxLen, len(invVal))
	}

	// Boundary mode
	gen.SetMode(generator.ModeBoundary)
	minLen := int64(5)
	constraints.MinLen = &minLen
	bVal := gen.Generate(schema, constraints).(string)
	if int64(len(bVal)) != minLen && int64(len(bVal)) != maxLen {
		t.Errorf("expected boundary length %d or %d, got %d", minLen, maxLen, len(bVal))
	}
}
