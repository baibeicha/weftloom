package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/internal/spec/openapi"
	"github.com/baibeicha/weftloom/internal/spec/proto"
	"github.com/baibeicha/weftloom/internal/spec/ws"
)

var (
	validateSpecPaths []string
	validateSpecType  string
)

var validateCmd = &cobra.Command{
	Use:   "validate",
	Short: "Validate a specification file or directory without running tests",
	RunE: func(cmd *cobra.Command, args []string) error {
		if len(validateSpecPaths) == 0 {
			return errors.NewConfigError("--file flag is required", nil)
		}

		var s *model.Spec
		var err error

		switch validateSpecType {
		case "openapi":
			s, err = openapi.LoadFile(validateSpecPaths[0])
		case "ws":
			s, err = ws.LoadFile(validateSpecPaths[0])
		default:
			s, err = proto.LoadFiles(validateSpecPaths)
		}

		if err != nil {
			return err
		}

		idx, err := spec.Normalize(s)
		if err != nil {
			return errors.NewSpecError("specification normalization failed", err)
		}

		opCount := len(idx.Operations)
		svcCount := len(s.Services)
		fmt.Printf("Validation PASSED: %s (%d services, %d operations, %d schemas indexed)\n",
			s.Name, svcCount, opCount, len(idx.Types))
		return nil
	},
}

func init() {
	validateCmd.Flags().StringSliceVarP(&validateSpecPaths, "file", "f", []string{}, "Path to specification file(s) or directories")
	validateCmd.Flags().StringVarP(&validateSpecType, "type", "y", "proto", "Type of specification (proto, openapi, ws)")
	if err := validateCmd.MarkFlagRequired("file"); err != nil {
		fmt.Fprintf(os.Stderr, "failed to mark flag required: %v\n", err)
	}
}
