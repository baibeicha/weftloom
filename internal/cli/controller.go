package cli

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/baibeicha/weftloom/internal/cluster/controller"
	"github.com/baibeicha/weftloom/internal/cluster/worker"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

var (
	ctrlListen           string
	ctrlAuthToken        string
	ctrlAuthTokenFile    string
	ctrlTLSCA            string
	ctrlTLSCert          string
	ctrlTLSKey           string
	ctrlHeartbeatTimeout time.Duration
	ctrlReadinessTimeout time.Duration
	ctrlStartDelay       time.Duration

	ctrlLocalWorkerEnabled     bool
	ctrlLocalWorkerMaxRps      int64
	ctrlLocalWorkerMaxSenders  int32
	ctrlLocalWorkerMaxInflight int32
)

var controllerCmd = &cobra.Command{
	Use:   "controller",
	Short: "Start a Weftloom cluster controller node",
	Long: `Start the central coordinator node for a distributed Weftloom cluster.
The controller manages worker registration, heartbeat supervision, spec distribution,
load allocation, synchronized start barriers, and real-time metric aggregation.`,
	RunE: runController,
}

func init() {
	controllerCmd.Flags().StringVar(&ctrlListen, "listen", ":9090", "TCP address to listen on for control plane and client RPCs")
	controllerCmd.Flags().StringVar(&ctrlAuthToken, "auth-token", "", "Shared authentication bearer token")
	controllerCmd.Flags().StringVar(&ctrlAuthTokenFile, "auth-token-file", "", "Path to file containing auth token")
	controllerCmd.Flags().StringVar(&ctrlTLSCA, "tls-ca", "", "Path to TLS CA certificate file for client authentication")
	controllerCmd.Flags().StringVar(&ctrlTLSCert, "tls-cert", "", "Path to TLS server certificate file")
	controllerCmd.Flags().StringVar(&ctrlTLSKey, "tls-key", "", "Path to TLS server private key file")
	controllerCmd.Flags().DurationVar(&ctrlHeartbeatTimeout, "heartbeat-timeout", 5*time.Second, "Maximum duration without heartbeat before marking worker dead")
	controllerCmd.Flags().DurationVar(&ctrlReadinessTimeout, "readiness-timeout", 10*time.Second, "Timeout waiting for all workers to become ready before aborting job")
	controllerCmd.Flags().DurationVar(&ctrlStartDelay, "start-delay", 1*time.Second, "Start delay barrier for synchronized clock execution across workers")

	controllerCmd.Flags().BoolVar(&ctrlLocalWorkerEnabled, "local-worker.enabled", false, "Run an embedded worker daemon on this controller node (hybrid mode)")
	controllerCmd.Flags().Int64Var(&ctrlLocalWorkerMaxRps, "local-worker.max-rps", 0, "Local worker maximum RPS limit (0 = unlimited)")
	controllerCmd.Flags().Int32Var(&ctrlLocalWorkerMaxSenders, "local-worker.max-senders", 0, "Local worker maximum senders limit")
	controllerCmd.Flags().Int32Var(&ctrlLocalWorkerMaxInflight, "local-worker.max-inflight", 0, "Local worker maximum inflight limit")
}

func runController(cmd *cobra.Command, args []string) error {
	token := ctrlAuthToken
	if token == "" && ctrlAuthTokenFile != "" {
		data, err := os.ReadFile(ctrlAuthTokenFile)
		if err != nil {
			return errors.NewConfigError("failed to read auth token file", err)
		}
		token = strings.TrimSpace(string(data))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	ctrlCfg := controller.Config{
		ListenAddr:       ctrlListen,
		AuthToken:        token,
		TLSCA:            ctrlTLSCA,
		TLSCert:          ctrlTLSCert,
		TLSKey:           ctrlTLSKey,
		HeartbeatTimeout: ctrlHeartbeatTimeout,
		ReadinessTimeout: ctrlReadinessTimeout,
		StartDelay:       ctrlStartDelay,
		AllowLocalWorker: ctrlLocalWorkerEnabled,
		Version:          "v0.3.0",
	}

	ctrl := controller.New(ctrlCfg)
	if err := ctrl.Start(ctx); err != nil {
		return err
	}
	defer ctrl.Stop()

	fmt.Printf("[Cluster] Weftloom Controller started on %s\n", ctrlListen)
	if ctrlTLSCert != "" {
		fmt.Printf("[Cluster] TLS enabled (Cert: %s)\n", ctrlTLSCert)
	}
	if token != "" {
		fmt.Printf("[Cluster] Authentication enabled\n")
	}

	// Hybrid Node: Local Worker
	if ctrlLocalWorkerEnabled {
		host, _ := os.Hostname()
		localWorkerID := fmt.Sprintf("ctrl-local-%s", host)

		// Determine target address for local worker
		workerTarget := ctrlListen
		if strings.HasPrefix(workerTarget, ":") {
			workerTarget = "localhost" + workerTarget
		} else {
			hostPart, portPart, err := net.SplitHostPort(workerTarget)
			if err == nil && (hostPart == "0.0.0.0" || hostPart == "") {
				workerTarget = net.JoinHostPort("localhost", portPart)
			}
		}

		localLimits := &pb.WorkerLimits{
			MaxRps:      ctrlLocalWorkerMaxRps,
			MaxSenders:  ctrlLocalWorkerMaxSenders,
			MaxInflight: ctrlLocalWorkerMaxInflight,
		}

		w := worker.New(worker.Config{
			WorkerID:       localWorkerID,
			ControllerAddr: workerTarget,
			AuthToken:      token,
			TLSCA:          ctrlTLSCA,
			TLSCert:        ctrlTLSCert,
			TLSKey:         ctrlTLSKey,
			Labels: map[string]string{
				protocol.LabelRole: protocol.RoleController,
			},
			Limits: localLimits,
		})

		go func() {
			slog.Info("Starting embedded local worker", "worker_id", localWorkerID)
			if err := w.Start(ctx); err != nil && ctx.Err() == nil {
				slog.Error("Embedded local worker stopped", "err", err)
			}
		}()
		defer w.Stop()
		fmt.Printf("[Cluster] Embedded local worker started (%s, role=controller)\n", localWorkerID)
	}

	// Wait for shutdown signal
	sig := <-sigCh
	fmt.Printf("\n[Cluster] Received signal %v, shutting down gracefully...\n", sig)
	cancel()
	ctrl.Stop()
	fmt.Println("[Cluster] Controller stopped.")

	return nil
}
