package executor

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/baibeicha/weftloom/internal/cluster/specbundle"
	"github.com/baibeicha/weftloom/internal/config"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/exec"
	"github.com/baibeicha/weftloom/internal/spec"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/internal/spec/ws"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
	"github.com/baibeicha/weftloom/pkg/dynamicgrpc"
	"github.com/baibeicha/weftloom/pkg/dynamichttp"
	"github.com/baibeicha/weftloom/pkg/dynamicws"
	"github.com/baibeicha/weftloom/pkg/metrics"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// PreparedExecution encapsulates an initialized load worker and its runner.
type PreparedExecution struct {
	Assignment           *pb.Assignment
	EffectiveRPS         int64
	EffectiveSenders     int32
	EffectiveInflight    int32
	EffectiveConnections int32
	EffectiveStreams     int32
	TempDir              string

	task   exec.StreamWorker
	runner *exec.Runner
	cancel context.CancelFunc
}

// Prepare unpacks specifications, resolves local limits, and initializes the StreamWorker.
func Prepare(asgn *pb.Assignment, localLimits *pb.WorkerLimits) (*PreparedExecution, error) {
	if asgn == nil {
		return nil, errors.NewClusterError("nil assignment provided", nil)
	}

	// 1. Resolve effective limits (Local limits strictly override assigned values)
	effectiveRPS := asgn.TargetRps
	effectiveSenders := asgn.MaxSenders
	effectiveInflight := asgn.MaxInflight
	effectiveConns := asgn.MaxConnections
	effectiveStreams := asgn.MaxStreams

	if localLimits != nil {
		if localLimits.MaxRps > 0 && effectiveRPS > localLimits.MaxRps {
			effectiveRPS = localLimits.MaxRps
		}
		if localLimits.MaxSenders > 0 && effectiveSenders > localLimits.MaxSenders {
			effectiveSenders = localLimits.MaxSenders
		}
		if localLimits.MaxInflight > 0 && effectiveInflight > localLimits.MaxInflight {
			effectiveInflight = localLimits.MaxInflight
		}
		if localLimits.MaxConnections > 0 && effectiveConns > localLimits.MaxConnections {
			effectiveConns = localLimits.MaxConnections
		}
		if localLimits.MaxStreams > 0 && effectiveStreams > localLimits.MaxStreams {
			effectiveStreams = localLimits.MaxStreams
		}
	}

	// 2. Parse job config YAML if present
	var fileCfg config.FileConfig
	if asgn.JobConfigYaml != "" {
		if err := yaml.Unmarshal([]byte(asgn.JobConfigYaml), &fileCfg); err != nil {
			return nil, errors.NewConfigError("failed to parse job YAML config", err)
		}
	}

	// 3. Unpack spec bundle if present
	var tempDir string
	var entrypoints []string
	if asgn.SpecBundle != nil && len(asgn.SpecBundle.Files) > 0 {
		var err error
		tempDir, err = os.MkdirTemp("", fmt.Sprintf("weftloom_spec_%s_*", asgn.JobId))
		if err != nil {
			return nil, errors.NewSpecError("failed to create temp directory for specs", err)
		}

		entrypoints, err = specbundle.Unpack(asgn.SpecBundle, tempDir)
		if err != nil {
			_ = os.RemoveAll(tempDir)
			return nil, err
		}
	}

	// 4. Load API specification
	var apiSpec *model.Spec
	if len(entrypoints) > 0 {
		universalLoader := spec.NewUniversalLoader()
		var err error
		apiSpec, err = universalLoader.Load(entrypoints...)
		if err != nil {
			if tempDir != "" {
				_ = os.RemoveAll(tempDir)
			}
			return nil, err
		}
	}

	// 5. Build StreamWorker based on specification and config
	task, err := buildWorkerTask(fileCfg, apiSpec, int(effectiveConns))
	if err != nil {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, err
	}

	return &PreparedExecution{
		Assignment:           asgn,
		EffectiveRPS:         effectiveRPS,
		EffectiveSenders:     effectiveSenders,
		EffectiveInflight:    effectiveInflight,
		EffectiveConnections: effectiveConns,
		EffectiveStreams:     effectiveStreams,
		TempDir:              tempDir,
		task:                 task,
	}, nil
}

// Start begins load generation and writes metrics to the provided EventSink.
func (p *PreparedExecution) Start(ctx context.Context, sink metrics.EventSink) error {
	runCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel

	var duration time.Duration
	if p.Assignment.DurationMs > 0 {
		duration = time.Duration(p.Assignment.DurationMs) * time.Millisecond
	}

	runCfg := exec.RunnerConfig{
		Duration:    duration,
		RPS:         int(p.EffectiveRPS),
		Concurrency: int(p.EffectiveSenders),
		Timeout:     10 * time.Second,
	}

	p.runner = exec.NewRunnerWithSink(runCfg, p.task, sink)
	go func() {
		p.runner.Run(runCtx, nil)
	}()

	return nil
}

// Stop terminates the running execution gracefully.
func (p *PreparedExecution) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
}

// Cleanup removes any unpacked temporary specification files.
func (p *PreparedExecution) Cleanup() {
	if p.TempDir != "" {
		_ = os.RemoveAll(p.TempDir)
	}
}

func buildWorkerTask(fileCfg config.FileConfig, apiSpec *model.Spec, conns int) (exec.StreamWorker, error) {
	if apiSpec == nil {
		// If no spec, fallback to simple HTTP ping or mock
		return exec.UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
			time.Sleep(100 * time.Microsecond)
			return 100 * time.Microsecond, nil
		}), nil
	}

	target := fileCfg.Target
	svcName := fileCfg.Service
	methodName := fileCfg.Method

	var targetOp *model.Operation
	for i := range apiSpec.Services {
		svc := &apiSpec.Services[i]
		if svcName == "" || svc.Name == svcName || apiSpec.Name+"."+svc.Name == svcName {
			for j := range svc.Operations {
				op := &svc.Operations[j]
				if methodName == "" || op.Name == methodName {
					targetOp = op
					break
				}
			}
		}
		if targetOp != nil {
			break
		}
	}

	if targetOp == nil {
		return nil, errors.NewSpecError("operation not found in specification", nil)
	}

	switch targetOp.Transport {
	case model.TransportGRPC:
		mDesc, ok := targetOp.RawDescriptor.(protoreflect.MethodDescriptor)
		if !ok {
			return nil, errors.NewSpecError("operation descriptor is not a valid gRPC MethodDescriptor", nil)
		}
		var opts []dynamicgrpc.ClientOption
		if fileCfg.Insecure {
			opts = append(opts, dynamicgrpc.WithInsecure())
		} else if fileCfg.TLSCA != "" || fileCfg.TLSCert != "" {
			opts = append(opts, dynamicgrpc.WithTLS(fileCfg.TLSCA, fileCfg.TLSCert, fileCfg.TLSKey))
		}
		if fileCfg.TLSServerName != "" {
			opts = append(opts, dynamicgrpc.WithTLSServerName(fileCfg.TLSServerName))
		}
		if conns < 1 {
			conns = 1
		}
		opts = append(opts, dynamicgrpc.WithPoolSize(conns))

		client, err := dynamicgrpc.NewClient(target, mDesc, opts...)
		if err != nil {
			return nil, err
		}

		return exec.UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
			respMsg := client.GetResponseMessage()
			defer client.PutResponseMessage(respMsg)
			return client.BuildAndInvoke(ctx, targetOp.Input, respMsg)
		}), nil

	case model.TransportHTTP:
		routeInfo, ok := targetOp.RawDescriptor.(map[string]string)
		if !ok {
			return nil, errors.NewSpecError("operation descriptor is not valid HTTP route info", nil)
		}
		client, err := dynamichttp.NewClient(target, routeInfo, fileCfg.Headers, fileCfg.TLSServerName)
		if err != nil {
			return nil, err
		}
		return exec.UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
			return client.BuildAndInvoke(ctx, targetOp.Input)
		}), nil

	case model.TransportWS:
		wsCfg, ok := targetOp.RawDescriptor.(*ws.Config)
		if !ok {
			return nil, errors.NewSpecError("operation descriptor is not a valid WebSocket config", nil)
		}
		return exec.StreamWorkerFunc(func(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter) error {
			client, err := dynamicws.NewClient(wsCfg)
			if err != nil {
				return err
			}
			defer client.Close()
			switch strings.ToLower(fileCfg.StreamMode) {
			case "fire-and-forget":
				return client.StreamFireAndForget(ctx, sink, 0, limiter)
			case "async-duplex":
				return client.StreamAsyncDuplex(ctx, sink, 0, limiter)
			default:
				return client.StreamPingPong(ctx, sink, 0, limiter)
			}
		}), nil

	default:
		return nil, errors.NewSpecError(fmt.Sprintf("unsupported transport: %s", targetOp.Transport), nil)
	}
}
