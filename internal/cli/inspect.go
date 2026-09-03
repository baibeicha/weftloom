package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/internal/spec/openapi"
	"github.com/baibeicha/weftloom/internal/spec/proto"
	"github.com/baibeicha/weftloom/internal/spec/ws"
)

var specPaths []string

var inspectCmd = &cobra.Command{
	Use:   "inspect",
	Short: "Inspect a specification file or directory",
}

func printSpec(spec *model.Spec) {
	fmt.Printf("API Name: %s\n", spec.Name)

	for _, svc := range spec.Services {
		fmt.Printf("\nService: %s\n", svc.Name)
		for _, op := range svc.Operations {
			inName := "none"
			if op.Input != nil {
				inName = string(op.Input.Type)
				if op.Input.Name != "" {
					inName = op.Input.Name
				}
			}
			outName := "none"
			if op.Output != nil {
				outName = string(op.Output.Type)
				if op.Output.Name != "" {
					outName = op.Output.Name
				}
			}

			streamSuffix := ""
			if op.Streaming != model.StreamingNone {
				streamSuffix = fmt.Sprintf(" (%s)", op.Streaming.String())
			}

			fmt.Printf("  - Method: %s%s\n", op.Name, streamSuffix)
			fmt.Printf("    Transport: %s\n", op.Transport)
			fmt.Printf("    Input:     %s\n", inName)
			if op.Input != nil && len(op.Input.Fields) > 0 {
				for _, f := range op.Input.Fields {
					constraintStr := formatConstraints(f.Constraints)
					optStr := ""
					if f.IsOptional {
						optStr = ", optional"
					}
					if f.IsRepeated {
						optStr = ", repeated"
					}
					if f.OneOfName != "" {
						optStr += fmt.Sprintf(", oneof=%s", f.OneOfName)
					}
					fieldType := "object"
					if f.Schema != nil {
						fieldType = string(f.Schema.Type)
						if f.Schema.WellKnown != "" {
							fieldType = fmt.Sprintf("well_known(%s)", f.Schema.WellKnown)
						}
					}
					fmt.Printf("      * %-15s : %-10s%s %s\n", f.Name, fieldType, optStr, constraintStr)
				}
			}
			fmt.Printf("    Output:    %s\n", outName)
		}
	}
}

func formatConstraints(c *model.Constraints) string {
	if c == nil {
		return ""
	}
	var parts []string
	if c.Len != nil {
		parts = append(parts, fmt.Sprintf("len=%d", *c.Len))
	}
	if c.MinLen != nil {
		parts = append(parts, fmt.Sprintf("min_len=%d", *c.MinLen))
	}
	if c.MaxLen != nil {
		parts = append(parts, fmt.Sprintf("max_len=%d", *c.MaxLen))
	}
	if c.Pattern != nil {
		parts = append(parts, fmt.Sprintf("pattern='%s'", *c.Pattern))
	}
	if c.Format != nil {
		parts = append(parts, fmt.Sprintf("format=%s", *c.Format))
	}
	if c.Gte != nil {
		parts = append(parts, fmt.Sprintf("gte=%v", *c.Gte))
	}
	if c.Gt != nil {
		parts = append(parts, fmt.Sprintf("gt=%v", *c.Gt))
	}
	if c.Lte != nil {
		parts = append(parts, fmt.Sprintf("lte=%v", *c.Lte))
	}
	if c.Lt != nil {
		parts = append(parts, fmt.Sprintf("lt=%v", *c.Lt))
	}
	if len(c.In) > 0 {
		parts = append(parts, fmt.Sprintf("in=%v", c.In))
	}
	if c.MinItems != nil {
		parts = append(parts, fmt.Sprintf("min_items=%d", *c.MinItems))
	}
	if c.MaxItems != nil {
		parts = append(parts, fmt.Sprintf("max_items=%d", *c.MaxItems))
	}
	if len(parts) == 0 {
		return ""
	}
	return fmt.Sprintf("[rules: %v]", parts)
}

var inspectProtoCmd = &cobra.Command{
	Use:   "proto",
	Short: "Inspect a .proto file or directory",
	RunE: func(cmd *cobra.Command, args []string) error {
		if len(specPaths) == 0 {
			return errors.NewConfigError("--file flag is required", nil)
		}
		spec, err := proto.LoadFiles(specPaths)
		if err != nil {
			return err
		}
		printSpec(spec)
		return nil
	},
}

var inspectOpenAPICmd = &cobra.Command{
	Use:   "openapi",
	Short: "Inspect an OpenAPI YAML/JSON file or remote URL",
	RunE: func(cmd *cobra.Command, args []string) error {
		if len(specPaths) == 0 {
			return errors.NewConfigError("--file flag is required", nil)
		}
		spec, err := openapi.LoadFile(specPaths[0])
		if err != nil {
			return err
		}
		printSpec(spec)
		return nil
	},
}

var inspectWSCmd = &cobra.Command{
	Use:   "ws",
	Short: "Inspect a WebSocket scenario YAML file",
	RunE: func(cmd *cobra.Command, args []string) error {
		if len(specPaths) == 0 {
			return errors.NewConfigError("--file flag is required", nil)
		}
		spec, err := ws.LoadFile(specPaths[0])
		if err != nil {
			return err
		}
		printSpec(spec)
		return nil
	},
}

func init() {
	inspectProtoCmd.Flags().StringSliceVarP(&specPaths, "file", "f", []string{}, "Path to .proto file(s) or directory")
	if err := inspectProtoCmd.MarkFlagRequired("file"); err != nil {
		fmt.Fprintf(os.Stderr, "failed to mark flag required: %v\n", err)
	}

	inspectOpenAPICmd.Flags().StringSliceVarP(&specPaths, "file", "f", []string{}, "Path to OpenAPI file or URL")
	if err := inspectOpenAPICmd.MarkFlagRequired("file"); err != nil {
		fmt.Fprintf(os.Stderr, "failed to mark flag required: %v\n", err)
	}

	inspectWSCmd.Flags().StringSliceVarP(&specPaths, "file", "f", []string{}, "Path to WebSocket scenario YAML file")
	if err := inspectWSCmd.MarkFlagRequired("file"); err != nil {
		fmt.Fprintf(os.Stderr, "failed to mark flag required: %v\n", err)
	}

	inspectCmd.AddCommand(inspectProtoCmd)
	inspectCmd.AddCommand(inspectOpenAPICmd)
	inspectCmd.AddCommand(inspectWSCmd)
}
