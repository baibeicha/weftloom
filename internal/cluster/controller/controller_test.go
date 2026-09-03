package controller

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/baibeicha/weftloom/internal/cluster/worker"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

func TestCluster_EndToEndExecution(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Setup in-memory bufconn listener
	lis := bufconn.Listen(2 * 1024 * 1024)
	bufDialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}

	// 2. Start Controller
	ctrl := New(Config{
		CustomListener:   lis,
		ReadinessTimeout: 5 * time.Second,
		StartDelay:       200 * time.Millisecond,
	})
	if err := ctrl.Start(ctx); err != nil {
		t.Fatalf("failed to start controller: %v", err)
	}
	defer ctrl.Stop()

	// 3. Start 2 Workers
	w1 := worker.New(worker.Config{
		WorkerID:          "node-1",
		CustomDialer:      bufDialer,
		HeartbeatInterval: 500 * time.Millisecond,
		MetricsWindow:     100 * time.Millisecond,
		Limits: &pb.WorkerLimits{
			MaxRps:      1000,
			MaxSenders:  50,
			MaxInflight: 100,
		},
	})
	w2 := worker.New(worker.Config{
		WorkerID:          "node-2",
		CustomDialer:      bufDialer,
		HeartbeatInterval: 500 * time.Millisecond,
		MetricsWindow:     100 * time.Millisecond,
		Limits: &pb.WorkerLimits{
			MaxRps:      1000,
			MaxSenders:  50,
			MaxInflight: 100,
		},
	})

	go func() { _ = w1.Start(ctx) }()
	defer w1.Stop()
	go func() { _ = w2.Start(ctx) }()
	defer w2.Stop()

	// 4. Create client to Controller
	clientConn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(bufDialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("failed to dial controller: %v", err)
	}
	defer clientConn.Close()

	client := pb.NewControllerServiceClient(clientConn)

	// Wait for workers to connect
	var clusterStatus *pb.ClusterStatusResponse
	for i := 0; i < 20; i++ {
		clusterStatus, err = client.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
		if err == nil && clusterStatus.ActiveWorkersCount == 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if clusterStatus == nil || clusterStatus.ActiveWorkersCount != 2 {
		t.Fatalf("expected 2 active workers, got %v", clusterStatus)
	}
	if clusterStatus.TotalClusterRpsCapacity != 2000 {
		t.Fatalf("expected capacity 2000, got %d", clusterStatus.TotalClusterRpsCapacity)
	}

	// 5. Submit a Job
	jobYAML := BuildJobYAML("localhost:50051", "TestService", "Echo", "grpc", 60, 4, 600*time.Millisecond, 12345, nil)
	submitResp, err := client.SubmitJob(ctx, &pb.SubmitJobRequest{
		JobConfigYaml:      jobYAML,
		AllocatorAlgorithm: protocol.AllocEqual,
		CapacityMode:       protocol.CapStrict,
	})
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	if submitResp.JobId == "" {
		t.Fatal("expected non-empty JobId from SubmitJob")
	}

	// 6. Watch Job execution until completion
	watchStream, err := client.WatchJob(ctx, &pb.WatchJobRequest{JobId: submitResp.JobId})
	if err != nil {
		t.Fatalf("WatchJob failed: %v", err)
	}

	var finalStatus *pb.JobStatusResponse
	timeout := time.After(5 * time.Second)

	for {
		select {
		case <-timeout:
			t.Fatal("timed out waiting for job completion")
		default:
		}

		st, err := watchStream.Recv()
		if err != nil {
			break
		}
		finalStatus = st
		if isTerminal(st.State) {
			break
		}
	}

	if finalStatus == nil {
		t.Fatal("expected final status report")
	}
	if finalStatus.State != pb.JobState_JOB_STATE_COMPLETED {
		t.Fatalf("expected COMPLETED state, got %s (err: %s)", finalStatus.State, finalStatus.ErrorMessage)
	}
	if finalStatus.Summary == nil || finalStatus.Summary.MessagesSent == 0 {
		t.Fatalf("expected messages to be sent and aggregated in summary: %+v", finalStatus.Summary)
	}
}

func TestCluster_StopJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lis := bufconn.Listen(2 * 1024 * 1024)
	bufDialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}

	ctrl := New(Config{
		CustomListener:   lis,
		ReadinessTimeout: 5 * time.Second,
		StartDelay:       100 * time.Millisecond,
	})
	if err := ctrl.Start(ctx); err != nil {
		t.Fatalf("failed to start controller: %v", err)
	}
	defer ctrl.Stop()

	w := worker.New(worker.Config{
		WorkerID:          "node-single",
		CustomDialer:      bufDialer,
		HeartbeatInterval: 500 * time.Millisecond,
		MetricsWindow:     100 * time.Millisecond,
		Limits: &pb.WorkerLimits{
			MaxRps: 500,
		},
	})
	go func() { _ = w.Start(ctx) }()
	defer w.Stop()

	clientConn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(bufDialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer clientConn.Close()

	client := pb.NewControllerServiceClient(clientConn)

	// Wait for registration
	for i := 0; i < 20; i++ {
		st, _ := client.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
		if st != nil && st.ActiveWorkersCount == 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Submit long 10-second job
	jobYAML := BuildJobYAML("localhost:50051", "TestService", "Echo", "grpc", 50, 2, 10*time.Second, 1, nil)
	submitResp, err := client.SubmitJob(ctx, &pb.SubmitJobRequest{
		JobConfigYaml: jobYAML,
	})
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	time.Sleep(300 * time.Millisecond)

	// Stop Job
	stopResp, err := client.StopJob(ctx, &pb.StopJobRequest{
		JobId:  submitResp.JobId,
		Reason: "test_cancel",
	})
	if err != nil {
		t.Fatalf("StopJob failed: %v", err)
	}
	if !stopResp.Stopped {
		t.Fatal("expected Stopped=true")
	}

	jobStatus, err := client.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: submitResp.JobId})
	if err != nil {
		t.Fatalf("GetJobStatus failed: %v", err)
	}
	if jobStatus.State != pb.JobState_JOB_STATE_CANCELLED {
		t.Fatalf("expected state CANCELLED, got %s", jobStatus.State)
	}
}
