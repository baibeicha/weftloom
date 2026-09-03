package generator

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/model"
)

// DataSourceGenerator feeds data row-by-row or record-by-record from an external dataset (CSV or JSON).
type DataSourceGenerator struct {
	records  []map[string]interface{}
	idx      uint64
	fallback ValueGenerator
}

// NewDataSourceGenerator creates a new data source generator from a list of records.
func NewDataSourceGenerator(records []map[string]interface{}, fallback ValueGenerator) *DataSourceGenerator {
	if fallback == nil {
		fallback = NewGenerator(0)
	}
	return &DataSourceGenerator{
		records:  records,
		fallback: fallback,
	}
}

// LoadDataSourceFromCSV reads a CSV file with header row and converts rows to data records.
func LoadDataSourceFromCSV(path string, fallback ValueGenerator) (*DataSourceGenerator, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.NewConfigError(fmt.Sprintf("failed to open CSV data source: %s", path), err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, errors.NewConfigError(fmt.Sprintf("failed to read CSV data source: %s", path), err)
	}

	if len(records) < 2 {
		return nil, errors.NewConfigError(fmt.Sprintf("CSV data source %s must contain a header and at least one data row", path), nil)
	}

	headers := records[0]
	data := make([]map[string]interface{}, 0, len(records)-1)

	for _, row := range records[1:] {
		m := make(map[string]interface{}, len(headers))
		for i, h := range headers {
			if i < len(row) {
				valStr := row[i]
				// Attempt numeric conversion if possible
				if intVal, err := strconv.ParseInt(valStr, 10, 64); err == nil {
					m[h] = intVal
				} else if floatVal, err := strconv.ParseFloat(valStr, 64); err == nil {
					m[h] = floatVal
				} else if boolVal, err := strconv.ParseBool(valStr); err == nil {
					m[h] = boolVal
				} else {
					m[h] = valStr
				}
			}
		}
		data = append(data, m)
	}

	return NewDataSourceGenerator(data, fallback), nil
}

// LoadDataSourceFromJSON reads a JSON file (array of objects or single object) into data records.
func LoadDataSourceFromJSON(path string, fallback ValueGenerator) (*DataSourceGenerator, error) {
	bytes, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.NewConfigError(fmt.Sprintf("failed to read JSON data source: %s", path), err)
	}

	var data []map[string]interface{}
	if err := json.Unmarshal(bytes, &data); err != nil {
		// Try single object
		var single map[string]interface{}
		if errSingle := json.Unmarshal(bytes, &single); errSingle == nil {
			data = []map[string]interface{}{single}
		} else {
			return nil, errors.NewConfigError(fmt.Sprintf("failed to parse JSON data source: %s", path), err)
		}
	}

	if len(data) == 0 {
		return nil, errors.NewConfigError(fmt.Sprintf("JSON data source %s contains no records", path), nil)
	}

	return NewDataSourceGenerator(data, fallback), nil
}

// NextRecord retrieves the next record in circular order.
func (d *DataSourceGenerator) NextRecord() map[string]interface{} {
	if len(d.records) == 0 {
		return nil
	}
	idx := atomic.AddUint64(&d.idx, 1) - 1
	return d.records[idx%uint64(len(d.records))]
}

// Generate implements ValueGenerator.
func (d *DataSourceGenerator) Generate(schema *model.Schema, c *model.Constraints) interface{} {
	if schema == nil {
		return nil
	}

	rec := d.NextRecord()
	if rec == nil {
		return d.fallback.Generate(schema, c)
	}

	if schema.Type == model.TypeObject {
		obj := make(map[string]interface{})
		for _, f := range schema.Fields {
			if val, exists := rec[f.Name]; exists {
				obj[f.Name] = val
			} else if val, exists := rec[f.OriginalName]; exists {
				obj[f.Name] = val
			} else {
				obj[f.Name] = d.fallback.Generate(f.Schema, f.Constraints)
			}
		}
		return obj
	}

	// For scalar or array schemas
	return d.fallback.Generate(schema, c)
}
