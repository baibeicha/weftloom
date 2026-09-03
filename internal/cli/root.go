package cli

import (
	"log/slog"

	"github.com/baibeicha/bblib/logger"
	"github.com/spf13/cobra"
)

var (
	verbose bool
	debug   bool
	quiet   bool
)

var rootCmd = &cobra.Command{
	Use:   "weft",
	Short: "Weftloom is a high-performance contract-aware load testing tool",
	Long:  "Weftloom reads .proto, OpenAPI, and WebSocket specs to generate realistic, constraint-aware traffic with microsecond precision and coordinated omission correction.",
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		level := "info"
		if verbose || debug {
			level = "debug"
		}
		if quiet {
			level = "error"
		}
		_, err := logger.New(logger.WithLevel(level))
		if err != nil {
			return err
		}
		slog.Debug("Logger initialized", "level", level, "debug", debug)
		return nil
	},
}

// Execute adds all child commands to the root command and sets flags appropriately.
func Execute() error {
	return rootCmd.Execute()
}

func init() {
	rootCmd.PersistentFlags().BoolVarP(&verbose, "verbose", "v", false, "Enable verbose output")
	rootCmd.PersistentFlags().BoolVar(&debug, "debug", false, "Enable deep debug logging and stack traces")
	rootCmd.PersistentFlags().BoolVarP(&quiet, "quiet", "q", false, "Suppress non-essential progress output")

	rootCmd.AddCommand(runCmd)
	rootCmd.AddCommand(inspectCmd)
	rootCmd.AddCommand(validateCmd)
	rootCmd.AddCommand(versionCmd)

	// Distributed Cluster Commands
	rootCmd.AddCommand(controllerCmd)
	rootCmd.AddCommand(workerCmd)
	rootCmd.AddCommand(jobCmd)
	rootCmd.AddCommand(clusterCmd)
}
