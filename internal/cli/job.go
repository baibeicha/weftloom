package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	"github.com/baibeicha/weftloom/internal/cluster/specbundle"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

var (
	jobControllerAddr string
	jobAuthToken      string
	jobAuthTokenFile  string
	jobTLSCA          string
	jobTLSCert        string
	jobTLSKey         string

	jobConfigFile   string
	jobBundlePath   string
	jobAllocator    string
	jobCapacityMode string
	jobTargetLabels []string
	jobWatch        bool

	jobStopReason string
)

var jobCmd = &cobra.Command{
	Use:   "job",
	Short: "Manage and monitor distributed load testing jobs",
}

var jobSubmitCmd = &cobra.Command{
	Use:   "submit",
	Short: "Submit a new load test job to the cluster",
	RunE:  runJobSubmit,
}

var jobStatusCmd = &cobra.Command{
	Use:   "status <job_id>",
	Short: "Get the status and aggregated metrics of a job",
	Args:  cobra.ExactArgs(1),
	RunE:  runJobStatus,
}

var jobStopCmd = &cobra.Command{
	Use:   "stop <job_id>",
	Short: "Stop a running or scheduled job",
	Args:  cobra.ExactArgs(1),
	RunE:  runJobStop,
}

var jobWatchCmd = &cobra.Command{
	Use:   "watch <job_id>",
	Short: "Watch real-time execution progress of a job",
	Args:  cobra.ExactArgs(1),
	RunE:  runJobWatch,
}

func init() {
	jobCmd.PersistentFlags().StringVar(&jobControllerAddr, "controller", "localhost:9090", "Address of the cluster controller")
	jobCmd.PersistentFlags().StringVar(&jobAuthToken, "auth-token", "", "Shared authentication bearer token")
	jobCmd.PersistentFlags().StringVar(&jobAuthTokenFile, "auth-token-file", "", "Path to file containing auth token")
	jobCmd.PersistentFlags().StringVar(&jobTLSCA, "tls-ca", "", "Path to TLS CA certificate file")
	jobCmd.PersistentFlags().StringVar(&jobTLSCert, "tls-cert", "", "Path to TLS client certificate file")
	jobCmd.PersistentFlags().StringVar(&jobTLSKey, "tls-key", "", "Path to TLS client private key file")

	// Submit flags
	jobSubmitCmd.Flags().StringVarP(&jobConfigFile, "config", "c", "", "Path to Weftloom job config YAML (required)")
	jobSubmitCmd.Flags().StringVar(&jobBundlePath, "bundle", "", "Path to spec bundle file or directory of proto/OpenAPI specs")
	jobSubmitCmd.Flags().StringVar(&jobAllocator, "allocator", protocol.AllocEqual, "Allocation algorithm: equal, capacity, labels")
	jobSubmitCmd.Flags().StringVar(&jobCapacityMode, "capacity-mode", protocol.CapStrict, "Capacity enforcement mode: strict, best_effort, capped")
	jobSubmitCmd.Flags().StringSliceVar(&jobTargetLabels, "target-labels", nil, "Target worker labels filter (e.g. --target-labels dc=eu-west)")
	jobSubmitCmd.Flags().BoolVarP(&jobWatch, "watch", "w", false, "Stream real-time progress until the job finishes")
	_ = jobSubmitCmd.MarkFlagRequired("config")

	// Stop flags
	jobStopCmd.Flags().StringVar(&jobStopReason, "reason", "user_requested_stop", "Reason for stopping the job")

	jobCmd.AddCommand(jobSubmitCmd)
	jobCmd.AddCommand(jobStatusCmd)
	jobCmd.AddCommand(jobStopCmd)
	jobCmd.AddCommand(jobWatchCmd)
}

func runJobSubmit(cmd *cobra.Command, args []string) error {
	configData, err := os.ReadFile(jobConfigFile)
	if err != nil {
		return errors.NewConfigError("failed to read job config file", err)
	}

	var bundle *pb.SpecBundle
	if jobBundlePath != "" {
		info, err := os.Stat(jobBundlePath)
		if err != nil {
			return errors.NewConfigError("failed to stat bundle path", err)
		}
		if info.IsDir() {
			bundle, err = packDirectoryToBundle(jobBundlePath)
			if err != nil {
				return err
			}
		} else {
			bundleData, err := os.ReadFile(jobBundlePath)
			if err != nil {
				return errors.NewConfigError("failed to read bundle file", err)
			}
			bundle = &pb.SpecBundle{}
			if err := proto.Unmarshal(bundleData, bundle); err != nil {
				// If not serialized bundle protobuf, treat as single spec file
				bundle, err = specbundle.Pack("proto", []string{jobBundlePath}, []string{jobBundlePath})
				if err != nil {
					return err
				}
			}
		}
	}

	conn, err := dialController(jobControllerAddr, jobAuthToken, jobAuthTokenFile, jobTLSCA, jobTLSCert, jobTLSKey)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControllerServiceClient(conn)
	labelsMap := parseLabels(jobTargetLabels)

	req := &pb.SubmitJobRequest{
		JobConfigYaml:      string(configData),
		SpecBundle:         bundle,
		AllocatorAlgorithm: jobAllocator,
		CapacityMode:       jobCapacityMode,
		TargetLabels:       labelsMap,
	}

	resp, err := client.SubmitJob(context.Background(), req)
	if err != nil {
		return errors.NewClusterError("failed to submit job to cluster", err)
	}

	fmt.Printf("[Cluster] Job submitted successfully!\n")
	fmt.Printf("  Job ID:         %s\n", resp.JobId)
	fmt.Printf("  State:          %s\n", resp.State)
	fmt.Printf("  Requested RPS:  %d\n", resp.RequestedRps)
	fmt.Printf("  Effective RPS:  %d\n", resp.EffectiveRps)
	fmt.Printf("  Duration:       %v\n", time.Duration(resp.DurationMs)*time.Millisecond)
	fmt.Printf("  Assigned Nodes: %d\n\n", len(resp.Workers))

	if jobWatch {
		return streamJobWatch(context.Background(), client, resp.JobId)
	}

	fmt.Printf("Run 'weft job watch %s' to monitor live progress.\n", resp.JobId)
	return nil
}

func runJobStatus(cmd *cobra.Command, args []string) error {
	jobID := args[0]
	conn, err := dialController(jobControllerAddr, jobAuthToken, jobAuthTokenFile, jobTLSCA, jobTLSCert, jobTLSKey)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControllerServiceClient(conn)
	resp, err := client.GetJobStatus(context.Background(), &pb.GetJobStatusRequest{JobId: jobID})
	if err != nil {
		return errors.NewClusterError(fmt.Sprintf("failed to get status for job %s", jobID), err)
	}

	printJobStatus(resp)
	return nil
}

func runJobStop(cmd *cobra.Command, args []string) error {
	jobID := args[0]
	conn, err := dialController(jobControllerAddr, jobAuthToken, jobAuthTokenFile, jobTLSCA, jobTLSCert, jobTLSKey)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControllerServiceClient(conn)
	resp, err := client.StopJob(context.Background(), &pb.StopJobRequest{
		JobId:  jobID,
		Reason: jobStopReason,
	})
	if err != nil {
		return errors.NewClusterError(fmt.Sprintf("failed to stop job %s", jobID), err)
	}

	fmt.Printf("[Cluster] %s (Job ID: %s)\n", resp.Message, resp.JobId)
	return nil
}

func runJobWatch(cmd *cobra.Command, args []string) error {
	jobID := args[0]
	conn, err := dialController(jobControllerAddr, jobAuthToken, jobAuthTokenFile, jobTLSCA, jobTLSCert, jobTLSKey)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControllerServiceClient(conn)
	return streamJobWatch(context.Background(), client, jobID)
}

func streamJobWatch(ctx context.Context, client pb.ControllerServiceClient, jobID string) error {
	stream, err := client.WatchJob(ctx, &pb.WatchJobRequest{JobId: jobID})
	if err != nil {
		return errors.NewClusterError(fmt.Sprintf("failed to watch job %s", jobID), err)
	}

	fmt.Printf("Watching job %s (Ctrl+C to detach)...\n\n", jobID)
	for {
		resp, err := stream.Recv()
		if err != nil {
			break
		}

		// Clear line or print concise periodic status
		curRPS := 0.0
		sent := int64(0)
		p99 := "0ms"
		if resp.Summary != nil {
			curRPS = resp.Summary.CurrentRps
			sent = resp.Summary.MessagesSent
			p99 = fmt.Sprintf("%.2fms", float64(resp.Summary.LatencyP99Micros)/1000.0)
		}

		fmt.Printf("\r[%s] State: %-14s | Rate: %6.1f RPS | Sent: %8d | P99: %7s | Nodes: %d",
			time.Now().Format("15:04:05"),
			resp.State.String(),
			curRPS,
			sent,
			p99,
			len(resp.Workers),
		)

		if isTerminal(resp.State) {
			fmt.Printf("\n\nJob finished with state: %s\n", resp.State)
			if resp.ErrorMessage != "" {
				fmt.Printf("Error: %s\n", resp.ErrorMessage)
			}
			printJobStatus(resp)
			break
		}
	}
	return nil
}

func printJobStatus(resp *pb.JobStatusResponse) {
	fmt.Printf("\n=======================================================\n")
	fmt.Printf(" Job Status: %s\n", resp.JobId)
	fmt.Printf("=======================================================\n")
	fmt.Printf(" State:          %s\n", resp.State)
	if resp.ErrorMessage != "" {
		fmt.Printf(" Error:          %s\n", resp.ErrorMessage)
	}
	fmt.Printf(" Target RPS:     %d\n", resp.RequestedRps)
	fmt.Printf(" Effective RPS:  %d\n", resp.EffectiveRps)
	fmt.Printf(" Epoch:          %d\n", resp.Epoch)
	fmt.Printf(" Duration:       %v\n", time.Duration(resp.DurationMs)*time.Millisecond)

	if len(resp.Workers) > 0 {
		fmt.Printf("\n--- Assigned Workers (%d) ---\n", len(resp.Workers))
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(w, "Worker ID\tState\tEffective RPS\tSent\tReceived\tErrors")
		for _, ws := range resp.Workers {
			_, _ = fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\t%d\n",
				ws.WorkerId, ws.State, ws.EffectiveRps, ws.MessagesSent, ws.MessagesReceived, ws.ErrorsCount)
		}
		_ = w.Flush()
	}

	if resp.Summary != nil {
		fmt.Printf("\n--- Aggregated Metrics ---\n")
		fmt.Printf(" Total Sent:     %d\n", resp.Summary.MessagesSent)
		fmt.Printf(" Total Received: %d\n", resp.Summary.MessagesReceived)
		fmt.Printf(" Total Errors:   %d\n", resp.Summary.TotalErrors)
		fmt.Printf(" Success Rate:   %.2f%%\n", resp.Summary.SuccessRate)
		fmt.Printf(" Actual RPS:     %.2f\n", resp.Summary.ActualRps)
		fmt.Printf(" Latency Min:    %.2fms\n", float64(resp.Summary.LatencyMinMicros)/1000.0)
		fmt.Printf(" Latency Mean:   %.2fms\n", float64(resp.Summary.LatencyMeanMicros)/1000.0)
		fmt.Printf(" Latency P50:    %.2fms\n", float64(resp.Summary.LatencyP50Micros)/1000.0)
		fmt.Printf(" Latency P90:    %.2fms\n", float64(resp.Summary.LatencyP90Micros)/1000.0)
		fmt.Printf(" Latency P99:    %.2fms\n", float64(resp.Summary.LatencyP99Micros)/1000.0)
		fmt.Printf(" Latency Max:    %.2fms\n", float64(resp.Summary.LatencyMaxMicros)/1000.0)
	}
	fmt.Printf("=======================================================\n\n")
}

func packDirectoryToBundle(dir string) (*pb.SpecBundle, error) {
	var filePaths []string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		ext := strings.ToLower(filepath.Ext(path))
		if ext == ".proto" || ext == ".yaml" || ext == ".yml" || ext == ".json" {
			filePaths = append(filePaths, path)
		}
		return nil
	})
	if err != nil {
		return nil, errors.NewConfigError("failed to scan specs from directory", err)
	}
	return specbundle.Pack("proto", nil, filePaths)
}

func isTerminal(state pb.JobState) bool {
	return state == pb.JobState_JOB_STATE_COMPLETED ||
		state == pb.JobState_JOB_STATE_FAILED ||
		state == pb.JobState_JOB_STATE_CANCELLED
}
