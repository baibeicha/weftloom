package main

import (
	"fmt"
	"os"

	"github.com/baibeicha/bblib/logger"
	"github.com/baibeicha/weftloom/internal/cli"
	"github.com/baibeicha/weftloom/internal/errors"
)

func main() {
	_, _ = logger.New(logger.WithLevel("info"))

	if err := cli.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(errors.GetExitCode(err))
	}
}
