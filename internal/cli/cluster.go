package cli

import (
	"context"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
)

var (
	clusterControllerAddr string
	clusterAuthToken      string
	clusterAuthTokenFile  string
	clusterTLSCA          string
	clusterTLSCert        string
	clusterTLSKey         string
)

var clusterCmd = &cobra.Command{
	Use:   "cluster",
	Short: "Inspect and monitor Weftloom cluster topology and workers",
}

var clusterStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Display connected workers, hardware limits, and cluster capacity",
	RunE:  runClusterStatus,
}

var clusterWatchCmd = &cobra.Command{
	Use:   "watch",
	Short: "Watch cluster topology and worker status changes in real time",
	RunE:  runClusterWatch,
}

func init() {
	clusterCmd.PersistentFlags().StringVar(&clusterControllerAddr, "controller", "localhost:9090", "Address of the cluster controller")
	clusterCmd.PersistentFlags().StringVar(&clusterAuthToken, "auth-token", "", "Shared authentication bearer token")
	clusterCmd.PersistentFlags().StringVar(&clusterAuthTokenFile, "auth-token-file", "", "Path to file containing auth token")
	clusterCmd.PersistentFlags().StringVar(&clusterTLSCA, "tls-ca", "", "Path to TLS CA certificate file")
	clusterCmd.PersistentFlags().StringVar(&clusterTLSCert, "tls-cert", "", "Path to TLS client certificate file")
	clusterCmd.PersistentFlags().StringVar(&clusterTLSKey, "tls-key", "", "Path to TLS client private key file")

	clusterCmd.AddCommand(clusterStatusCmd)
	clusterCmd.AddCommand(clusterWatchCmd)
}

func runClusterStatus(cmd *cobra.Command, args []string) error {
	conn, err := dialController(clusterControllerAddr, clusterAuthToken, clusterAuthTokenFile, clusterTLSCA, clusterTLSCert, clusterTLSKey)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControllerServiceClient(conn)
	resp, err := client.GetClusterStatus(context.Background(), &pb.GetClusterStatusRequest{})
	if err != nil {
		return errors.NewClusterError("failed to get cluster status", err)
	}

	printClusterStatus(resp)
	return nil
}

func runClusterWatch(cmd *cobra.Command, args []string) error {
	conn, err := dialController(clusterControllerAddr, clusterAuthToken, clusterAuthTokenFile, clusterTLSCA, clusterTLSCert, clusterTLSKey)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControllerServiceClient(conn)
	stream, err := client.WatchCluster(context.Background(), &pb.WatchClusterRequest{})
	if err != nil {
		return errors.NewClusterError("failed to watch cluster", err)
	}

	fmt.Printf("Watching cluster status on %s (Ctrl+C to stop)...\n\n", clusterControllerAddr)
	for {
		resp, err := stream.Recv()
		if err != nil {
			break
		}
		// Clear screen escape sequence
		fmt.Print("\033[H\033[2J")
		printClusterStatus(resp)
	}
	return nil
}

func printClusterStatus(resp *pb.ClusterStatusResponse) {
	fmt.Printf("========================================================================================\n")
	fmt.Printf(" Weftloom Cluster Overview\n")
	fmt.Printf("========================================================================================\n")
	fmt.Printf(" Active Workers:          %d\n", resp.ActiveWorkersCount)
	fmt.Printf(" Total Capacity (RPS):    %d\n", resp.TotalClusterRpsCapacity)
	fmt.Printf(" Active Jobs:             %d\n", resp.ActiveJobsCount)
	if len(resp.ActiveJobIds) > 0 {
		fmt.Printf(" Active Job IDs:          %v\n", resp.ActiveJobIds)
	}
	fmt.Println()

	if len(resp.Workers) == 0 {
		fmt.Println(" No workers currently connected to the cluster.")
		fmt.Printf("========================================================================================\n\n")
		return
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "Worker ID\tState\tAddr\tOS/Arch\tCPUs\tMax RPS\tQueue\tLag\tActive Job\tHeartbeat")
	for _, worker := range resp.Workers {
		addr := ""
		osArch := ""
		cpus := int32(0)
		if worker.NodeInfo != nil {
			addr = worker.NodeInfo.Addr
			osArch = fmt.Sprintf("%s/%s", worker.NodeInfo.Os, worker.NodeInfo.Arch)
			cpus = worker.NodeInfo.CpuCount
		}

		maxRPS := int64(0)
		if worker.Limits != nil {
			maxRPS = worker.Limits.MaxRps
		}

		queueDepth := int32(0)
		lagMs := int64(0)
		if worker.CurrentPressure != nil {
			queueDepth = worker.CurrentPressure.SenderQueueDepth
			lagMs = worker.CurrentPressure.ScheduleLagMs
		}

		hbAgo := ""
		if worker.LastHeartbeatUnixNano > 0 {
			hbTime := time.Unix(0, worker.LastHeartbeatUnixNano)
			hbAgo = time.Since(hbTime).Truncate(time.Millisecond).String() + " ago"
		}

		activeJob := worker.CurrentJobId
		if activeJob == "" {
			activeJob = "-"
		}

		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%dms\t%s\t%s\n",
			worker.NodeInfo.WorkerId,
			worker.State,
			addr,
			osArch,
			cpus,
			maxRPS,
			queueDepth,
			lagMs,
			activeJob,
			hbAgo,
		)
	}
	_ = w.Flush()
	fmt.Printf("========================================================================================\n\n")
}
