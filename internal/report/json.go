package report

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

type JSONReporter struct {
	writer io.Writer
	pretty bool
}

func NewJSONReporter(w io.Writer, pretty bool) *JSONReporter {
	if w == nil {
		w = os.Stdout
	}
	return &JSONReporter{writer: w, pretty: pretty}
}

func (r *JSONReporter) Render(s metrics.Summary) error {
	var data []byte
	var err error

	if r.pretty {
		data, err = json.MarshalIndent(s, "", "  ")
	} else {
		data, err = json.Marshal(s)
	}

	if err != nil {
		return fmt.Errorf("failed to marshal JSON summary: %w", err)
	}

	_, err = fmt.Fprintln(r.writer, string(data))
	return err
}
