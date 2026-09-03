package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/spf13/cobra"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/baibeicha/bblib/logger"
	"github.com/baibeicha/weftloom/internal/config"
	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/exec"
	"github.com/baibeicha/weftloom/internal/report"
	"github.com/baibeicha/weftloom/internal/spec"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/internal/spec/ws"
	"github.com/baibeicha/weftloom/internal/tui"
	"github.com/baibeicha/weftloom/pkg/dynamicgrpc"
	"github.com/baibeicha/weftloom/pkg/dynamichttp"
	"github.com/baibeicha/weftloom/pkg/dynamicws"
	"github.com/baibeicha/weftloom/pkg/generator"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

var (
	runConfigFile      string
	runSpecPaths       []string
	runService         string
	runMethod          string
	runTarget          string
	runCount           int
	runTimeout         time.Duration
	runDuration        time.Duration
	runRPS             int
	runConcurrency     int
	runSpecType        string
	runStreamMode      string
	runSeed            int64
	runDryRun          bool
	runOutput          string
	runHeaders         []string
	runInsecure        bool
	runTLSCA           string
	runTLSCert         string
	runTLSKey          string
	runTLSServerName   string
	runGenMode         string
	runDataSource      string
	runWarmup          time.Duration
	runCooldown        time.Duration
	runProfile         string
	runHTMLReport      string
	runTUI             bool
	runForce           bool
	runPProfPort       int
	runDebugFlag       bool
	runHunter          bool
	runHunterStartRPS  int
	runHunterStepRPS   int
	runHunterStepDur   time.Duration
	runHunterMaxRPS    int
	runSLOP99          time.Duration
	runSLOErrorRate    float64
)

var runCmd = &cobra.Command{
	Use:   "run",
	Short: "Execute a load test against gRPC, HTTP, or WebSocket endpoints",
	Run: func(cmd *cobra.Command, args []string) {
		if err := executeRun(cmd); err != nil {
			fmt.Fprintln(os.Stderr, err.Error())
			os.Exit(errors.GetExitCode(err))
		}
	},
}

func parseHeaders(slice []string) map[string]string {
	m := make(map[string]string)
	for _, h := range slice {
		parts := strings.SplitN(h, "=", 2)
		if len(parts) == 2 {
			m[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		} else {
			parts = strings.SplitN(h, ":", 2)
			if len(parts) == 2 {
				m[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
			}
		}
	}
	return m
}

type grpcScenarioStepExecutor struct {
	client    *dynamicgrpc.Client
	schema    *model.Schema
	templates map[string]string
}

func (g *grpcScenarioStepExecutor) Execute(ctx context.Context, state map[string]interface{}) (time.Duration, map[string]interface{}, error) {
	return g.client.ExecuteScenarioStep(ctx, g.schema, g.templates, state)
}

type httpScenarioStepExecutor struct {
	client    *dynamichttp.Client
	schema    *model.Schema
	templates map[string]string
}

func (h *httpScenarioStepExecutor) Execute(ctx context.Context, state map[string]interface{}) (time.Duration, map[string]interface{}, error) {
	return h.client.ExecuteScenarioStep(ctx, h.schema, h.templates, state)
}

func executeRun(cmd *cobra.Command) error {
	var loadedCfg *config.FileConfig

	// If config file is specified or default exists, load it
	if runConfigFile != "" {
		cfg, err := config.Load(runConfigFile)
		if err != nil {
			return err
		}
		loadedCfg = cfg

		if !cmd.Flags().Changed("file") && len(cfg.Files) > 0 {
			baseDir := filepath.Dir(runConfigFile)
			resolvedPaths := make([]string, len(cfg.Files))
			for i, p := range cfg.Files {
				if filepath.IsAbs(p) {
					resolvedPaths[i] = p
				} else if _, err := os.Stat(p); err == nil {
					resolvedPaths[i] = p
				} else {
					resolvedPaths[i] = filepath.Join(baseDir, p)
				}
			}
			runSpecPaths = resolvedPaths
		}
		if !cmd.Flags().Changed("service") && cfg.Service != "" {
			runService = cfg.Service
		}
		if !cmd.Flags().Changed("method") && cfg.Method != "" {
			runMethod = cfg.Method
		}
		if !cmd.Flags().Changed("target") && cfg.Target != "" {
			runTarget = cfg.Target
		}
		if !cmd.Flags().Changed("count") && cfg.Count > 0 {
			runCount = cfg.Count
		}
		if !cmd.Flags().Changed("duration") && cfg.Duration > 0 {
			runDuration = cfg.Duration
		}
		if !cmd.Flags().Changed("rps") && cfg.RPS > 0 {
			runRPS = cfg.RPS
		}
		if !cmd.Flags().Changed("concurrency") && cfg.Concurrency > 0 {
			runConcurrency = cfg.Concurrency
		}
		if !cmd.Flags().Changed("timeout") && cfg.Timeout > 0 {
			runTimeout = cfg.Timeout
		}
		if !cmd.Flags().Changed("seed") && cfg.Seed != 0 {
			runSeed = cfg.Seed
		}
		if !cmd.Flags().Changed("type") && cfg.Type != "" {
			runSpecType = cfg.Type
		}
		if !cmd.Flags().Changed("stream-mode") && cfg.StreamMode != "" {
			runStreamMode = cfg.StreamMode
		}
		if !cmd.Flags().Changed("output") && cfg.Output != "" {
			runOutput = cfg.Output
		}
		if !cmd.Flags().Changed("warmup") && cfg.Warmup > 0 {
			runWarmup = cfg.Warmup
		}
		if !cmd.Flags().Changed("cooldown") && cfg.Cooldown > 0 {
			runCooldown = cfg.Cooldown
		}
		if !cmd.Flags().Changed("profile") && cfg.Profile != "" {
			runProfile = cfg.Profile
		}
		if !cmd.Flags().Changed("html") && cfg.HTMLReport != "" {
			runHTMLReport = cfg.HTMLReport
		}
		if !cmd.Flags().Changed("tui") && cfg.TUI != nil {
			runTUI = *cfg.TUI
		}
		if !cmd.Flags().Changed("force") && cfg.Force {
			runForce = cfg.Force
		}
		if !cmd.Flags().Changed("pprof") && !cmd.Flags().Changed("pprof-port") && cfg.PProfPort > 0 {
			runPProfPort = cfg.PProfPort
		}
		if !cmd.Flags().Changed("debug") && cfg.Debug {
			runDebugFlag = cfg.Debug
		}
		if !cmd.Flags().Changed("tls-server-name") && cfg.TLSServerName != "" {
			runTLSServerName = cfg.TLSServerName
		}
		if !cmd.Flags().Changed("mode") && cfg.Mode != "" {
			runGenMode = cfg.Mode
		}
		if !cmd.Flags().Changed("data-source") && cfg.DataSource != "" {
			runDataSource = cfg.DataSource
		}
		if len(runHeaders) == 0 && len(cfg.Headers) > 0 {
			for k, v := range cfg.Headers {
				runHeaders = append(runHeaders, k+"="+v)
			}
		}

		if cfg.Hunter != nil {
			if !cmd.Flags().Changed("hunter") && cfg.Hunter.Enabled {
				runHunter = true
			}
			if !cmd.Flags().Changed("hunter-start-rps") && cfg.Hunter.StartRPS > 0 {
				runHunterStartRPS = cfg.Hunter.StartRPS
			}
			if !cmd.Flags().Changed("hunter-step-rps") && cfg.Hunter.StepRPS > 0 {
				runHunterStepRPS = cfg.Hunter.StepRPS
			}
			if !cmd.Flags().Changed("hunter-step-duration") && cfg.Hunter.StepDuration > 0 {
				runHunterStepDur = cfg.Hunter.StepDuration
			}
			if !cmd.Flags().Changed("hunter-max-rps") && cfg.Hunter.MaxRPS > 0 {
				runHunterMaxRPS = cfg.Hunter.MaxRPS
			}
			if !cmd.Flags().Changed("slo-p99") && cfg.Hunter.SLO.LatencyP99 > 0 {
				runSLOP99 = cfg.Hunter.SLO.LatencyP99
			}
			if !cmd.Flags().Changed("slo-error-rate") && cfg.Hunter.SLO.ErrorRate > 0 {
				runSLOErrorRate = cfg.Hunter.SLO.ErrorRate
			}
		}

		if cfg.SLO != nil {
			if !cmd.Flags().Changed("slo-p99") && cfg.SLO.LatencyP99 > 0 {
				runSLOP99 = cfg.SLO.LatencyP99
			}
			if !cmd.Flags().Changed("slo-error-rate") && cfg.SLO.ErrorRate > 0 {
				runSLOErrorRate = cfg.SLO.ErrorRate
			}
		}
	}

	if runSpecType == "ws" {
		if runService == "" {
			runService = "DefaultService"
		}
		if runMethod == "" {
			runMethod = "scenario"
		}
	}

	hasScenarios := loadedCfg != nil && len(loadedCfg.Scenarios) > 0

	if len(runSpecPaths) == 0 || (!hasScenarios && (runService == "" || runMethod == "" || runTarget == "")) {
		return errors.NewConfigError("flags --file, --service, --method, and --target are required (or specify via --config / scenarios)", nil)
	}

	if runDebugFlag || debug {
		_, _ = logger.New(logger.WithLevel("debug"))
	}

	// Security guards validation
	if err := ValidateSecurityGuards(runTarget, runRPS, runConcurrency, runCount, runDuration, runForce); err != nil {
		return err
	}

	// Start pprof profiling server if requested
	if runPProfPort > 0 {
		go func() {
			addr := fmt.Sprintf("localhost:%d", runPProfPort)
			slog.Info("pprof HTTP server running", "url", fmt.Sprintf("http://%s/debug/pprof/", addr))
			if err := http.ListenAndServe(addr, nil); err != nil {
				slog.Warn("pprof server stopped", "err", err)
			}
		}()
	}

	// Mode and Seed setup
	if runGenMode != "" {
		generator.SetGlobalMode(generator.Mode(runGenMode))
	}
	if runDataSource != "" {
		ext := strings.ToLower(filepath.Ext(runDataSource))
		if ext == ".csv" {
			if _, err := generator.LoadDataSourceFromCSV(runDataSource, nil); err != nil {
				return err
			}
			slog.Debug("Loaded CSV data source", "path", runDataSource)
		} else if ext == ".json" {
			if _, err := generator.LoadDataSourceFromJSON(runDataSource, nil); err != nil {
				return err
			}
			slog.Debug("Loaded JSON data source", "path", runDataSource)
		}
	}
	if runSeed != 0 {
		generator.SetGlobalSeed(runSeed)
		slog.Debug("Generator seeded", "seed", runSeed)
	}

	slog.Debug("Starting Weftloom run",
		"type", runSpecType,
		"target", runTarget,
		"service", runService,
		"method", runMethod,
		"rps", runRPS,
		"duration", runDuration,
		"concurrency", runConcurrency,
		"seed", runSeed,
		"mode", runGenMode,
	)

	universalLoader := spec.NewUniversalLoader()
	apiSpec, err := universalLoader.Load(runSpecPaths...)
	if err != nil {
		return err
	}

	headersMap := parseHeaders(runHeaders)

	var grpcOpts []dynamicgrpc.ClientOption
	if runInsecure {
		grpcOpts = append(grpcOpts, dynamicgrpc.WithInsecure())
	} else if runTLSCA != "" || runTLSCert != "" {
		grpcOpts = append(grpcOpts, dynamicgrpc.WithTLS(runTLSCA, runTLSCert, runTLSKey))
	}
	if runTLSServerName != "" {
		grpcOpts = append(grpcOpts, dynamicgrpc.WithTLSServerName(runTLSServerName))
	}
	if len(headersMap) > 0 {
		grpcOpts = append(grpcOpts, dynamicgrpc.WithMetadata(headersMap))
	}
	grpcOpts = append(grpcOpts, dynamicgrpc.WithPoolSize(runConcurrency/10+1))

	var task exec.StreamWorker
	var targetOp *model.Operation

	if hasScenarios {
		// Multi-step Scenario Execution Mode
		scCfg := loadedCfg.Scenarios[0]
		var steps []exec.ScenarioStep

		for _, st := range scCfg.Steps {
			stepTarget := st.Target
			if stepTarget == "" {
				stepTarget = runTarget
			}
			stepSvc := st.Service
			if stepSvc == "" {
				stepSvc = runService
			}

			var op *model.Operation
			for i := range apiSpec.Services {
				svc := &apiSpec.Services[i]
				if stepSvc == "" || svc.Name == stepSvc || apiSpec.Name+"."+svc.Name == stepSvc {
					for j := range svc.Operations {
						if svc.Operations[j].Name == st.Method {
							op = &svc.Operations[j]
							break
						}
					}
				}
				if op != nil {
					break
				}
			}

			if op == nil {
				return errors.NewSpecError(fmt.Sprintf("scenario step method '%s' not found in spec services", st.Method), nil)
			}

			if op.Transport == model.TransportGRPC {
				mDesc, ok := op.RawDescriptor.(protoreflect.MethodDescriptor)
				if !ok {
					return errors.NewSpecError("operation descriptor is not a valid gRPC MethodDescriptor", nil)
				}
				client, err := dynamicgrpc.NewClient(stepTarget, mDesc, grpcOpts...)
				if err != nil {
					return err
				}
				defer client.Close()

				stepExec := &grpcScenarioStepExecutor{
					client:    client,
					schema:    op.Input,
					templates: st.Templates,
				}
				steps = append(steps, exec.ScenarioStep{
					Name:      st.Method,
					Executor:  stepExec,
					Captures:  st.Captures,
					Templates: st.Templates,
				})
			} else if op.Transport == model.TransportHTTP {
				routeInfo, ok := op.RawDescriptor.(map[string]string)
				if !ok {
					return errors.NewSpecError("operation descriptor is not valid HTTP route info", nil)
				}
				client, err := dynamichttp.NewClient(stepTarget, routeInfo, headersMap, runTLSServerName)
				if err != nil {
					return err
				}
				defer client.Close()

				stepExec := &httpScenarioStepExecutor{
					client:    client,
					schema:    op.Input,
					templates: st.Templates,
				}
				steps = append(steps, exec.ScenarioStep{
					Name:      st.Method,
					Executor:  stepExec,
					Captures:  st.Captures,
					Templates: st.Templates,
				})
			}
		}

		task = exec.NewScenarioWorker(exec.Scenario{
			Name:   scCfg.Name,
			Weight: scCfg.Weight,
			Steps:  steps,
		})
		runService = "Scenario"
		runMethod = scCfg.Name
	} else {
		// Single Operation Mode
		for i := range apiSpec.Services {
			svc := &apiSpec.Services[i]
			if svc.Name == runService || apiSpec.Name+"."+svc.Name == runService {
				for j := range svc.Operations {
					op := &svc.Operations[j]
					if op.Name == runMethod {
						targetOp = op
						break
					}
				}
			}
		}

		if targetOp == nil {
			return errors.NewSpecError(fmt.Sprintf("operation '%s' not found in service '%s'", runMethod, runService), nil)
		}

		// DRY-RUN MODE: preview payload and execution plan without executing traffic
		if runDryRun {
			fmt.Printf("\n--- [DRY RUN] Plan Preview ---\n")
			fmt.Printf("API Spec:    %s\n", apiSpec.Name)
			fmt.Printf("Target:      %s\n", runTarget)
			fmt.Printf("Service:     %s\n", runService)
			fmt.Printf("Method:      %s (%s)\n", runMethod, targetOp.Transport)
			fmt.Printf("Concurrency: %d workers\n", runConcurrency)
			if runRPS > 0 {
				fmt.Printf("Rate Limit:  %d RPS\n", runRPS)
			} else {
				fmt.Printf("Rate Limit:  Unlimited\n")
			}
			if runDuration > 0 {
				fmt.Printf("Duration:    %v\n", runDuration)
			} else {
				fmt.Printf("Count:       %d requests\n", runCount)
			}
			if runSeed != 0 {
				fmt.Printf("Seed:        %d (deterministic)\n", runSeed)
			}
			if len(headersMap) > 0 {
				fmt.Printf("Headers:     %v\n", headersMap)
			}

			sampleData := generator.Generate(targetOp.Input, nil)
			sampleJSON, _ := json.MarshalIndent(sampleData, "", "  ")
			fmt.Printf("\nSample Request Payload:\n%s\n", string(sampleJSON))
			fmt.Printf("------------------------------\n")
			return nil
		}

		if targetOp.Transport == model.TransportGRPC {
			mDesc, ok := targetOp.RawDescriptor.(protoreflect.MethodDescriptor)
			if !ok {
				return errors.NewSpecError("operation descriptor is not a valid gRPC MethodDescriptor", nil)
			}

			client, err := dynamicgrpc.NewClient(runTarget, mDesc, grpcOpts...)
			if err != nil {
				return err
			}
			defer client.Close()

			if targetOp.Streaming != model.StreamingNone {
				countForStream := runCount
				if runDuration > 0 {
					countForStream = 0
				}
				task = exec.StreamWorkerFunc(func(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter) error {
					switch runStreamMode {
					case "fire-and-forget":
						return client.StreamFireAndForget(ctx, targetOp.Input, sink, countForStream, limiter)
					case "async-duplex":
						return client.StreamAsyncDuplex(ctx, targetOp.Input, sink, countForStream, limiter)
					default:
						return client.StreamPingPong(ctx, targetOp.Input, sink, countForStream, limiter)
					}
				})
			} else {
				task = exec.UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
					respMsg := client.GetResponseMessage()
					defer client.PutResponseMessage(respMsg)
					return client.BuildAndInvoke(ctx, targetOp.Input, respMsg)
				})
			}
		} else if targetOp.Transport == model.TransportHTTP {
			routeInfo, ok := targetOp.RawDescriptor.(map[string]string)
			if !ok {
				return errors.NewSpecError("operation descriptor is not valid HTTP route info", nil)
			}
			client, err := dynamichttp.NewClient(runTarget, routeInfo, headersMap, runTLSServerName)
			if err != nil {
				return err
			}
			defer client.Close()

			task = exec.UnaryWorkerAdapter(func(ctx context.Context) (time.Duration, error) {
				return client.BuildAndInvoke(ctx, targetOp.Input)
			})
		} else if targetOp.Transport == model.TransportWS {
			wsCfg, ok := targetOp.RawDescriptor.(*ws.Config)
			if !ok {
				return errors.NewSpecError("operation descriptor is not a valid WebSocket config", nil)
			}

			countForStream := runCount
			if runDuration > 0 {
				countForStream = 0
			}
			task = exec.StreamWorkerFunc(func(ctx context.Context, sink metrics.EventSink, limiter *rate.Limiter) error {
				client, err := dynamicws.NewClient(wsCfg)
				if err != nil {
					return err
				}
				defer client.Close()
				switch runStreamMode {
				case "fire-and-forget":
					return client.StreamFireAndForget(ctx, sink, countForStream, limiter)
				case "async-duplex":
					return client.StreamAsyncDuplex(ctx, sink, countForStream, limiter)
				default:
					return client.StreamPingPong(ctx, sink, countForStream, limiter)
				}
			})
		} else {
			return errors.NewSpecError(fmt.Sprintf("unsupported transport type: %s", targetOp.Transport), nil)
		}
	}

	var loadProfile *exec.LoadProfile
	switch runProfile {
	case "ramp-up":
		loadProfile = exec.NewRampProfile(runRPS/10+1, runRPS, runDuration)
	case "step":
		loadProfile = exec.NewStepProfile(runRPS/4+1, runRPS/4+1, runRPS, runDuration/4)
	case "spike":
		loadProfile = exec.NewSpikeProfile(runRPS, runRPS*3, runDuration/3, runDuration/3)
	}

	collector := metrics.NewCollector()

	runCfg := exec.RunnerConfig{
		Count:       runCount,
		Duration:    runDuration,
		RPS:         runRPS,
		Concurrency: runConcurrency,
		Timeout:     runTimeout,
		IsStream:    (targetOp != nil && targetOp.Streaming != model.StreamingNone) || hasScenarios,
		Warmup:      runWarmup,
		Cooldown:    runCooldown,
		Profile:     loadProfile,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	progressCh := make(chan metrics.Summary, 20)

	transportName := "grpc"
	if targetOp != nil {
		transportName = string(targetOp.Transport)
	} else if hasScenarios {
		transportName = "scenario"
	}

	useTUI := runTUI && !quiet && strings.EqualFold(runOutput, "console")

	// HUNTER MODE EXECUTION
	if runHunter {
		hConfig := config.HunterConfig{
			Enabled:      true,
			StartRPS:     runHunterStartRPS,
			StepRPS:      runHunterStepRPS,
			StepDuration: runHunterStepDur,
			MaxRPS:       runHunterMaxRPS,
			SLO: config.SLOConfig{
				LatencyP99: runSLOP99,
				ErrorRate:  runSLOErrorRate,
			},
		}

		hunter := exec.NewHunterRunner(hConfig, runCfg, task, collector)

		if useTUI {
			hunterUpdateCh := make(chan tui.HunterLiveMsg, 20)
			hunter.OnLiveUpdate = func(step int, targetRPS int, safeRPS int, live metrics.Summary, completed []exec.HunterStepResult, isDone bool, rep *exec.HunterReport) {
				select {
				case hunterUpdateCh <- tui.HunterLiveMsg{
					CurrentStep:     step,
					TargetRPS:       targetRPS,
					SafeCapacityRPS: safeRPS,
					LiveSummary:     live,
					CompletedSteps:  completed,
					IsDone:          isDone,
					FinalReport:     rep,
				}:
				default:
				}
			}

			hunterModel := tui.NewHunterModel(
				hunterUpdateCh,
				runService,
				runMethod,
				runTarget,
				transportName,
				runSLOP99,
				runSLOErrorRate,
			)
			prog := tea.NewProgram(hunterModel, tea.WithAltScreen())

			var hunterReport *exec.HunterReport
			var runErr error
			go func() {
				hunterReport, runErr = hunter.Run(ctx, progressCh)
				close(hunterUpdateCh)
			}()

			if _, err := prog.Run(); err != nil {
				slog.Debug("TUI hunter program exited with error", "err", err)
			}

			if runErr != nil {
				return runErr
			}
			if hunterReport != nil {
				fmt.Fprint(os.Stdout, tui.RenderHunterReport(hunterReport, runService, runMethod, runTarget, transportName))
			}
			return nil
		}

		hunterReport, err := hunter.Run(ctx, progressCh)
		if err != nil {
			return err
		}
		printHunterReport(os.Stdout, hunterReport)
		return nil
	}

	runner := exec.NewRunner(runCfg, task, collector)

	if useTUI {
		tuiModel := tui.NewModel(
			progressCh,
			runService,
			runMethod,
			runTarget,
			transportName,
			runConcurrency,
			runRPS,
			runSeed,
		)
		tuiModel.OnTogglePause = runner.TogglePause
		tuiModel.OnAdjustRPS = func(delta int) {
			current := runner.GetCurrentTargetRPS()
			runner.SetRPS(current + delta)
		}
		prog := tea.NewProgram(tuiModel, tea.WithAltScreen())

		go func() {
			runner.Run(ctx, progressCh)
			close(progressCh)
		}()

		if _, err := prog.Run(); err != nil {
			slog.Debug("TUI program exited with error", "err", err)
		}
	} else {
		consoleRep := report.NewConsoleReporter(os.Stdout)
		var printWg sync.WaitGroup
		printWg.Add(1)

		go func() {
			defer printWg.Done()
			for sum := range progressCh {
				if !quiet && strings.EqualFold(runOutput, "console") {
					consoleRep.PrintLive(sum)
				}
			}
			if !quiet && strings.EqualFold(runOutput, "console") {
				consoleRep.ClearLive()
			}
		}()

		runner.Run(ctx, progressCh)
		close(progressCh)
		printWg.Wait()
	}

	summary := collector.Calculate()

	// Export HTML report if requested
	if runHTMLReport != "" || strings.EqualFold(runOutput, "html") {
		var htmlWriter = os.Stdout
		if runHTMLReport != "" {
			f, err := os.Create(runHTMLReport)
			if err != nil {
				return errors.NewReportError(fmt.Sprintf("failed to create HTML report file %s", runHTMLReport), err)
			}
			defer f.Close()
			htmlWriter = f
		}
		htmlRep := report.NewHTMLReporter(htmlWriter, "Weftloom Load Report - "+runService+"."+runMethod)
		if err := htmlRep.Render(summary); err != nil {
			return errors.NewReportError("failed to render HTML report", err)
		}
		if runHTMLReport != "" && !quiet && !strings.EqualFold(runOutput, "json") {
			fmt.Printf("\n[HTML Report Saved] %s\n", runHTMLReport)
		}
	}

	if strings.EqualFold(runOutput, "json") {
		jsonRep := report.NewJSONReporter(os.Stdout, true)
		return jsonRep.Render(summary)
	}

	if strings.EqualFold(runOutput, "html") {
		return nil
	}

	if useTUI {
		fmt.Fprint(os.Stdout, tui.RenderLayout(summary, runService, runMethod, runTarget, transportName, runConcurrency, runRPS, true, false))
		return nil
	}

	consoleRep := report.NewConsoleReporter(os.Stdout)
	return consoleRep.Render(summary)
}

func printHunterReport(w io.Writer, rep *exec.HunterReport) {
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "=================== SLO CAPACITY HUNTER REPORT ===================")
	fmt.Fprintf(w, "Safe Capacity:       %d RPS\n", rep.SafeCapacityRPS)
	fmt.Fprintf(w, "Max Attempted:       %d RPS\n", rep.MaxAttemptedRPS)
	fmt.Fprintf(w, "Stop Reason:         %s\n", rep.StopReason)
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Step-by-Step Breakdown:")
	for _, st := range rep.Steps {
		status := "PASS"
		if !st.Result.Passed {
			status = "FAIL"
		}
		p99 := st.Result.Summary.MsgP99
		errCount := st.Result.Summary.TotalErrors
		fmt.Fprintf(w, "  Step %2d (%5d RPS): %-4s  (p99: %-9v, errs: %d)\n", st.StepIndex, st.TargetRPS, status, p99, errCount)
		if len(st.Result.Violations) > 0 {
			for _, v := range st.Result.Violations {
				fmt.Fprintf(w, "        └─ %s\n", v)
			}
		}
	}
	fmt.Fprintln(w, "==================================================================")
}

func init() {
	runCmd.Flags().StringVarP(&runConfigFile, "config", "C", "", "Path to configuration YAML file (e.g. weft.yaml)")
	runCmd.Flags().StringVarP(&runSpecType, "type", "y", "proto", "Type of spec (proto, openapi, ws)")
	runCmd.Flags().StringSliceVarP(&runSpecPaths, "file", "f", []string{}, "Path to the spec file(s) or directories")
	runCmd.Flags().StringVarP(&runService, "service", "s", "", "Full name of the service")
	runCmd.Flags().StringVarP(&runMethod, "method", "m", "", "Name of the method or OperationID")
	runCmd.Flags().StringVarP(&runTarget, "target", "t", "", "Target address (e.g. localhost:50051 or http://localhost:8080)")
	runCmd.Flags().IntVarP(&runCount, "count", "c", 1, "Number of requests to send (ignored if --duration is set)")
	runCmd.Flags().DurationVar(&runTimeout, "timeout", 5*time.Second, "Timeout per request")
	runCmd.Flags().DurationVarP(&runDuration, "duration", "d", 0, "Duration of the test (e.g. 10s, 1m). Overrides --count")
	runCmd.Flags().IntVarP(&runRPS, "rps", "r", 0, "Requests per second (0 = unlimited)")
	runCmd.Flags().IntVar(&runConcurrency, "concurrency", 50, "Max concurrent workers")
	runCmd.Flags().StringVar(&runStreamMode, "stream-mode", "ping-pong", "Stream mode: ping-pong, fire-and-forget, async-duplex")
	runCmd.Flags().Int64Var(&runSeed, "seed", 0, "Random seed for reproducible deterministic data generation")
	runCmd.Flags().BoolVar(&runDryRun, "dry-run", false, "Preview request payload and execution plan without sending traffic")
	runCmd.Flags().StringVarP(&runOutput, "output", "o", "console", "Output format: console, json, html")
	runCmd.Flags().StringVar(&runHTMLReport, "html", "", "Export beautiful standalone single-file HTML report to path (e.g. report.html)")
	runCmd.Flags().BoolVar(&runTUI, "tui", true, "Enable rich interactive terminal UI dashboard")
	runCmd.Flags().StringSliceVarP(&runHeaders, "header", "H", []string{}, "Custom metadata/headers (key=value or key:value)")
	runCmd.Flags().BoolVar(&runInsecure, "insecure", true, "Use insecure transport (no TLS)")
	runCmd.Flags().StringVar(&runTLSCA, "tls-ca", "", "Path to custom CA file")
	runCmd.Flags().StringVar(&runTLSCert, "tls-cert", "", "Path to client certificate file")
	runCmd.Flags().StringVar(&runTLSKey, "tls-key", "", "Path to client private key file")
	runCmd.Flags().StringVar(&runTLSServerName, "tls-server-name", "", "Custom SNI server name for TLS handshakes")
	runCmd.Flags().StringVar(&runGenMode, "mode", "valid", "Data generation mode: valid, boundary, invalid (fuzzing)")
	runCmd.Flags().StringVar(&runDataSource, "data-source", "", "Path to external CSV or JSON dataset for request payloads")
	runCmd.Flags().DurationVar(&runWarmup, "warmup", 0, "Warmup duration before main measurement")
	runCmd.Flags().DurationVar(&runCooldown, "cooldown", 0, "Cooldown duration after main measurement")
	runCmd.Flags().StringVar(&runProfile, "profile", "", "Load profile shape: constant, ramp-up, step, spike")
	runCmd.Flags().BoolVar(&runForce, "force", false, "Bypass safety guards for remote/external targets or extreme concurrency")
	runCmd.Flags().IntVar(&runPProfPort, "pprof", 0, "Enable pprof profiling server on given port (e.g. 6060)")
	runCmd.Flags().IntVar(&runPProfPort, "pprof-port", 0, "Enable pprof profiling server on given port (alias)")
	runCmd.Flags().BoolVar(&runDebugFlag, "debug", false, "Enable deep debug logging")

	// Hunter flags
	runCmd.Flags().BoolVar(&runHunter, "hunter", false, "Enable SLO-driven Capacity Hunter to automatically find max safe RPS")
	runCmd.Flags().IntVar(&runHunterStartRPS, "hunter-start-rps", 100, "Starting RPS for capacity hunter")
	runCmd.Flags().IntVar(&runHunterStepRPS, "hunter-step-rps", 100, "RPS increase per step for capacity hunter")
	runCmd.Flags().DurationVar(&runHunterStepDur, "hunter-step-duration", 5*time.Second, "Duration of each load step in capacity hunter")
	runCmd.Flags().IntVar(&runHunterMaxRPS, "hunter-max-rps", 50000, "Upper bound RPS limit for capacity hunter")
	runCmd.Flags().DurationVar(&runSLOP99, "slo-p99", 50*time.Millisecond, "SLO p99 latency threshold (e.g. 50ms)")
	runCmd.Flags().Float64Var(&runSLOErrorRate, "slo-error-rate", 0.01, "SLO error rate threshold (e.g. 0.01 for 1%)")
}