package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/baibeicha/weftloom/internal/cluster/worker"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

var (
	workerControllerAddr    string
	workerAuthToken         string
	workerAuthTokenFile     string
	workerTLSCA             string
	workerTLSCert           string
	workerTLSKey            string
	workerIDFlag            string
	workerLabelsRaw         []string
	workerMaxRPS            int64
	workerMaxSenders        int32
	workerMaxInflight       int32
	workerMaxConnections    int32
	workerMaxStreams        int32
	workerHeartbeatInterval time.Duration
	workerMetricsWindow     time.Duration
)

var workerCmd = &cobra.Command{
	Use:   "worker",
	Short: "Start a Weftloom cluster worker node",
	Long: `Start an execution worker node that connects to a Weftloom controller.
Workers receive compiled test specifications, execute high-concurrency load generation,
strictly enforce local hardware limits, and stream windowed metric batches back to the controller.`,
	RunE: runWorker,
}

func init() {
	workerCmd.Flags().StringVar(&workerControllerAddr, "controller", "localhost:9090", "Address of the Weftloom controller node")
	workerCmd.Flags().StringVar(&workerAuthToken, "auth-token", "", "Shared authentication bearer token")
	workerCmd.Flags().StringVar(&workerAuthTokenFile, "auth-token-file", "", "Path to file containing auth token")
	workerCmd.Flags().StringVar(&workerTLSCA, "tls-ca", "", "Path to TLS CA certificate file")
	workerCmd.Flags().StringVar(&workerTLSCert, "tls-cert", "", "Path to TLS client certificate file")
	workerCmd.Flags().StringVar(&workerTLSKey, "tls-key", "", "Path to TLS client private key file")
	workerCmd.Flags().StringVar(&workerIDFlag, "worker-id", "", "Unique worker identifier (defaults to hostname-pid)")
	workerCmd.Flags().StringSliceVar(&workerLabelsRaw, "labels", nil, "Node labels as key=value pairs (e.g. --labels dc=eu-west,gpu=false)")
	workerCmd.Flags().Int64Var(&workerMaxRPS, "max-rps", 0, "Maximum local RPS limit this worker will ever generate")
	workerCmd.Flags().Int32Var(&workerMaxSenders, "max-senders", 0, "Maximum local sender goroutines limit")
	workerCmd.Flags().Int32Var(&workerMaxInflight, "max-inflight", 0, "Maximum local inflight requests limit")
	workerCmd.Flags().Int32Var(&workerMaxConnections, "max-connections", 0, "Maximum local TCP connections limit")
	workerCmd.Flags().Int32Var(&workerMaxStreams, "max-streams", 0, "Maximum local HTTP/2 or gRPC multiplexed streams limit")
	workerCmd.Flags().DurationVar(&workerHeartbeatInterval, "heartbeat-interval", protocol.DefaultHeartbeatInterval, "Heartbeat reporting interval")
	workerCmd.Flags().DurationVar(&workerMetricsWindow, "metrics-window", protocol.DefaultMetricsWindow, "Metrics batch streaming window")
}

func runWorker(cmd *cobra.Command, args []string) error {
	token := workerAuthToken
	if token == "" && workerAuthTokenFile != "" {
		data, err := os.ReadFile(workerAuthTokenFile)
		if err != nil {
			return errors.NewConfigError("failed to read auth token file", err)
		}
		token = strings.TrimSpace(string(data))
	}

	labels := parseLabels(workerLabelsRaw)

	limits := &pb.WorkerLimits{
		MaxRps:         workerMaxRPS,
		MaxSenders:     workerMaxSenders,
		MaxInflight:    workerMaxInflight,
		MaxConnections: workerMaxConnections,
		MaxStreams:     workerMaxStreams,
	}

	w := worker.New(worker.Config{
		WorkerID:          workerIDFlag,
		ControllerAddr:    workerControllerAddr,
		AuthToken:         token,
		TLSCA:             workerTLSCA,
		TLSCert:           workerTLSCert,
		TLSKey:            workerTLSKey,
		Labels:            labels,
		Limits:            limits,
		HeartbeatInterval: workerHeartbeatInterval,
		MetricsWindow:     workerMetricsWindow,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	fmt.Printf("[Cluster] Starting Weftloom Worker connecting to %s...\n", workerControllerAddr)
	if workerMaxRPS > 0 {
		fmt.Printf("[Cluster] Local limit enforced: MaxRPS = %d\n", workerMaxRPS)
	}

	go func() {
		sig := <-sigCh
		fmt.Printf("\n[Cluster] Received signal %v, terminating worker cleanly...\n", sig)
		cancel()
		w.Stop()
	}()

	err := w.Start(ctx)
	if err != nil && ctx.Err() == nil {
		return err
	}

	fmt.Println("[Cluster] Worker exited.")
	return nil
}
