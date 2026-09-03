# Weftloom (`weft`)

<p align="center">
  <strong>Distributed, Contract-Aware High-Performance Load Testing Engine with Microsecond Precision</strong>
</p>

<p align="center">
  <a href="#installation">Installation</a> •
  <a href="#key-features">Features</a> •
  <a href="#architecture">Architecture</a> •
  <a href="#quick-start">Quick Start</a> •
  <a href="#examples-gallery">Examples Gallery</a> •
  <a href="#distributed-clustering">Distributed Cluster</a> •
  <a href="#streaming-modes">Streaming Modes</a> •
  <a href="#hunter-mode">Hunter Mode</a> •
  <a href="#cli-reference">Exhaustive CLI Reference</a>
</p>

---

## What is Weftloom?

**Weftloom** is a modern, high-concurrency load generation and capacity discovery engine designed specifically for microservice architectures. It natively reads **Protobuf (`.proto`)**, **OpenAPI 3.0 (REST)**, and **WebSocket** specifications to automatically synthesize constraint-aware, valid payloads without requiring code generation, pre-compilation, or local `protoc` installations.

Weftloom scales seamlessly from a single developer machine to a **horizontally distributed cluster** of hundreds of nodes, pacing requests with microsecond accuracy and eliminating **Coordinated Omission bias** using high-dynamic-range (HDR) histograms.

---

## Installation

### Prerequisites
- **Go**: Version 1.22 or higher (tested with Go 1.22 through 1.26).
- **Operating System**: Linux, macOS, or Windows (amd64 / arm64).

### Method 1: Using `go install` (Recommended)
```bash
go install github.com/baibeicha/weftloom/cmd/weft@latest
```
Ensure `$GOPATH/bin` (or `%USERPROFILE%\go\bin` on Windows) is in your system `PATH`.

---

### Method 2: Build from Source

#### On Linux / macOS:
```bash
# 1. Clone the repository
git clone https://github.com/baibeicha/weftloom.git
cd weftloom

# 2. Build the CLI binary and test server
make build
# or directly with Go:
go build -o bin/weft ./cmd/weft
go build -o bin/testserver ./cmd/testserver

# 3. (Optional) Install globally
sudo cp bin/weft /usr/local/bin/
```

#### On Windows (PowerShell / CMD):
```powershell
# 1. Clone the repository
git clone https://github.com/baibeicha/weftloom.git
cd weftloom

# 2. Build the CLI binary and test server
go build -o bin/weft.exe ./cmd/weft
go build -o bin/testserver.exe ./cmd/testserver

# 3. Verify installation
.\bin\weft.exe version
```

---

### Method 3: Shell Autocompletion
Generate completion scripts for your favorite shell:
```bash
# Bash
weft completion bash > /etc/bash_completion.d/weft

# Zsh
weft completion zsh > "${fpath[1]}/_weft"

# Fish
weft completion fish > ~/.config/fish/completions/weft.fish

# PowerShell
weft completion powershell | Out-String | Invoke-Expression
```

---

## Key Features

- 📜 **Contract-First Synthesis**: Directly ingests `.proto` files, OpenAPI 3.0 specs, and WebSocket definitions without code generation or local `protoc` installs.
- 🎯 **Constraint-Aware Data Generation**: Automatically generates synthetic payloads adhering to string lengths, regex patterns, numeric ranges, formats (`uuid`, `email`, `uri`, `date-time`), and protobuf `oneof` fields.
- 🎲 **Deterministic & Reproducible**: Fully reproducible test runs using the `--seed <int64>` flag.
- ⚡ **Multi-Protocol Dynamic Drivers**:
  - **gRPC**: Unary, Client Streaming, Server Streaming, and Bidirectional Streaming across **all 3 stream modes** (`ping-pong`, `fire-and-forget`, `async-duplex`).
  - **HTTP REST**: High-throughput HTTP/1.1 and HTTP/2 client with path parameters, query filters, and connection pooling.
  - **WebSocket**: Full duplex stream load testing with asynchronous frame matching and ping-pong modes.
- ⏱️ **Zero Coordinated Omission**: Dual latency measurement (Raw Wire vs. Corrected Latency) backed by HDR Histograms (1µs to 60s with 3 significant digits).
- 🔗 **Stateful Multi-Step Scenarios**: Multi-RPC customer journeys with runtime response captures (`captures`) and dynamic CEL expression templating (`templates`).
- 🏹 **SLO Capacity Hunter Mode**: Automatically steps up load until user-defined SLO thresholds (P99 latency, error rate) are breached to discover maximum safe system capacity.
- 📈 **Load Profiles & Adaptive Degrader**: Configurable traffic curves (`constant`, `ramp-up`, `step`, `spike`) with warmup/cooldown intervals and dynamic throttling on latency spikes.
- 🌐 **Distributed Clustering**:
  - Centralized **Controller** (`weft controller`) managing worker registration, heartbeats, and job lifecycles.
  - Autonomous **Workers** (`weft worker`) strictly enforcing local hardware limits.
  - In-memory **Spec Bundling** with SHA-256 validation.
  - Microsecond-synchronized **Start Barriers**.
  - Windowed metric streaming with real-time **HDR Histogram Merging**.
  - Terminal watch (`weft job submit --watch`) and cluster monitoring (`weft cluster status`).
- 📊 **Rich Observability**: Live terminal UI (Bubble Tea TUI), standalone single-file interactive HTML dashboard reports, and structured JSON output for CI/CD gates.

---

## Architecture

```mermaid
graph TD
    subgraph Control Plane
        CLI["Weftloom CLI (weft job submit / run)"]
        Controller["Weftloom Controller (:9090)"]
    end

    subgraph Distributed Cluster Nodes
        Worker1["Worker 1 (weft worker)"]
        Worker2["Worker 2 (weft worker)"]
        LocalWorker["Hybrid Node (embedded worker)"]
    end

    subgraph Target Systems
        GRPCTarget["gRPC Microservice (:50051)"]
        RESTTarget["OpenAPI REST API (:8080)"]
        WSTarget["WebSocket Server (:8080/ws)"]
    end

    CLI -->|Submit Spec Bundle & Job| Controller
    Worker1 -->|gRPC Bidirectional Stream| Controller
    Worker2 -->|gRPC Bidirectional Stream| Controller
    LocalWorker -->|In-Process Channel| Controller

    Worker1 -->|High-Rate Load| GRPCTarget
    Worker2 -->|High-Rate Load| RESTTarget
    LocalWorker -->|High-Rate Load| WSTarget
```

---

## Quick Start

### 1. Launch the Mock Test Server
Weftloom provides a high-performance mock test server with an in-memory stateful store (`OrderStore`) supporting gRPC (`:50051`), REST (`:8080`), and WebSocket (`:8080/ws`):
```bash
./bin/testserver.exe
```

### 2. Run Your First Load Test

#### A. gRPC Unary (150 RPS for 5 seconds)
```bash
weft run \
  --file examples/01_grpc_unary/order.proto \
  --service order.v1.OrderService \
  --method CreateOrder \
  --target localhost:50051 \
  --rps 150 \
  --duration 5s \
  --seed 42
```

#### B. OpenAPI REST Load Test
```bash
weft run \
  --type openapi \
  --file examples/03_openapi_rest/openapi.yaml \
  --service DefaultService \
  --method createOrder \
  --target http://localhost:8080 \
  --rps 120 \
  --duration 5s
```

#### C. WebSocket Load Test
```bash
weft run \
  --type ws \
  --file examples/04_websocket/ws_spec.yaml \
  --target ws://localhost:8080/ws \
  --rps 100 \
  --duration 5s
```

---

## Examples Gallery

Weftloom includes 10 ready-to-run demonstration suites located in the [`examples/`](./examples) directory:

| Directory | Topic | Description |
|---|---|---|
| [`01_grpc_unary/`](./examples/01_grpc_unary/) | gRPC Unary | Automatic payload synthesis, seed repeatability, HDR latency percentiles. |
| [`02_grpc_streaming/`](./examples/02_grpc_streaming/) | gRPC Streaming | **All 3 stream modes**: `ping-pong`, `fire-and-forget`, `async-duplex`, and server streaming. |
| [`03_openapi_rest/`](./examples/03_openapi_rest/) | OpenAPI 3.0 REST | Path parameters, query filters, and JSON body generation from `openapi.yaml`. |
| [`04_websocket/`](./examples/04_websocket/) | WebSocket | Full duplex framing and connection pooling across all 3 streaming modes. |
| [`05_scenarios_chaining/`](./examples/05_scenarios_chaining/) | Multi-Step Scenarios | `CreateOrder` $\to$ capture `id` $\to$ `GetOrder` $\to$ `UpdateOrderStatus` to `PAID`. |
| [`06_hunter_capacity/`](./examples/06_hunter_capacity/) | Hunter Mode | Automated capacity discovery detecting breaking point under SLO limits. |
| [`07_profiles_and_degradation/`](./examples/07_profiles_and_degradation/) | Profiles & Degrader | Warmup phase (2s) and linear `ramp-up` traffic profile with adaptive backoff. |
| [`08_distributed_cluster/`](./examples/08_distributed_cluster/) | Distributed Cluster | Controller + 2 Workers with synchronized start barriers and live `--watch`. |
| [`09_inspect_and_validate/`](./examples/09_inspect_and_validate/) | Inspect & Validate | `weft inspect` contract introspection and `weft validate` dry-run verification. |
| [`10_html_reporting/`](./examples/10_html_reporting/) | HTML & JSON Reports | Standalone interactive HTML reports and CI/CD JSON metrics exports. |

👉 *See [`examples/README.md`](./examples/README.md) for full instructions and one-line copy-paste commands.*

---

## Streaming Modes

Weftloom supports 3 streaming patterns for both **gRPC Bidirectional Streams** and **WebSocket**:

1. **`ping-pong`** (Default): Synchronous request-response over persistent stream. Client sends a message, waits for the server response, and records exact per-message round-trip time (RTT).
2. **`fire-and-forget`**: High-throughput outbound streaming. Client pumps messages continuously at target RPS without waiting for server ACKs (ideal for telemetry, ingestion pipelines, and event streaming).
3. **`async-duplex`**: Full duplex concurrent streaming. Independent sender goroutines pump messages at target RPS while asynchronous reader goroutines read and count incoming server messages concurrently.

Select the mode via CLI `--stream-mode <mode>` or YAML `stream_mode: <mode>`.

---

## Hunter Mode (Automated Capacity Discovery)

Instead of manually guessing safe load thresholds, **Hunter Mode** systematically steps up load rate until latency or error SLOs are breached:

```yaml
hunter:
  enabled: true
  start_rps: 50
  step_rps: 50
  step_duration: 1s
  max_rps: 1000
  slo:
    latency_p99: 100ms
    error_rate: 0.01 # 1% max error rate
```

Run via CLI:
```bash
weft run -C examples/06_hunter_capacity/hunter.yaml
```

Output:
```
=================== SLO CAPACITY HUNTER REPORT ===================
Safe Capacity:       1000 RPS
Max Attempted:       1000 RPS
Stop Reason:         Reached configured Max RPS limit (1000)

Step-by-Step Breakdown:
  Step  1 (   50 RPS): PASS  (p99: 4.44ms, errs: 0)
  Step  2 (  100 RPS): PASS  (p99: 5.45ms, errs: 0)
  ...
  Step 20 ( 1000 RPS): PASS  (p99: 3.59ms, errs: 0)
==================================================================
```

---

## Distributed Clustering

Scale load generation across multiple worker nodes coordinated by a central controller:

### 1. Start the Controller
```bash
weft controller --listen :9090
```

### 2. Connect Distributed Workers
```bash
# Terminal 2: Worker A
weft worker --controller localhost:9090 --worker-id worker-node-1 --max-rps 1000 --labels dc=eu-west,zone=a

# Terminal 3: Worker B
weft worker --controller localhost:9090 --worker-id worker-node-2 --max-rps 1000 --labels dc=eu-west,zone=b
```

### 3. Check Cluster Capacity
```bash
weft cluster status --controller localhost:9090
```

### 4. Submit Job with Real-Time Watch
```bash
weft job submit \
  --config examples/08_distributed_cluster/cluster_job.yaml \
  --bundle examples/08_distributed_cluster/order.proto \
  --controller localhost:9090 \
  --watch
```

---

## CLI Reference

### Global Flags
These flags are available across all commands:

| Flag | Shorthand | Default | Description |
|---|---|---|---|
| `--help` | `-h` | | Help for command |
| `--debug` | | `false` | Enable deep debug logging and stack traces |
| `--verbose` | `-v` | `false` | Enable verbose logging output |
| `--quiet` | `-q` | `false` | Suppress non-essential progress output |

---

### `weft run`
Execute a load test against gRPC, HTTP, or WebSocket endpoints.

```bash
weft run [flags]
```

| Flag | Shorthand | Type | Default | Description |
|---|---|---|---|---|
| `--config` | `-C` | `string` | `""` | Path to declarative YAML configuration file |
| `--type` | `-y` | `string` | `"proto"` | Type of spec: `proto`, `openapi`, `ws` |
| `--file` | `-f` | `[]string` | `[]` | Path to the spec file(s) or directories |
| `--service` | `-s` | `string` | `""` | Full name of the service |
| `--method` | `-m` | `string` | `""` | Name of the method or OperationID |
| `--target` | `-t` | `string` | `""` | Target address (e.g. `localhost:50051` or `http://localhost:8080`) |
| `--rps` | `-r` | `int` | `0` | Requests per second (`0` = unlimited) |
| `--count` | `-c` | `int` | `1` | Number of requests to send (ignored if `--duration` is set) |
| `--duration` | `-d` | `duration` | `0` | Duration of the test (e.g. `10s`, `1m`). Overrides `--count` |
| `--concurrency` | | `int` | `50` | Max concurrent worker routines |
| `--timeout` | | `duration` | `5s` | Timeout per request |
| `--seed` | | `int64` | `0` | Random seed for reproducible deterministic data generation |
| `--mode` | | `string` | `"valid"` | Data generation mode: `valid`, `boundary`, `invalid` (fuzzing) |
| `--data-source` | | `string` | `""` | Path to external CSV or JSON dataset for request payloads |
| `--stream-mode` | | `string` | `"ping-pong"` | Streaming pattern: `ping-pong`, `fire-and-forget`, `async-duplex` |
| `--profile` | | `string` | `""` | Load profile shape: `constant`, `ramp-up`, `step`, `spike` |
| `--warmup` | | `duration` | `0` | Warmup duration before main measurement |
| `--cooldown` | | `duration` | `0` | Cooldown duration after main measurement |
| `--hunter` | | `bool` | `false` | Enable SLO-driven Capacity Hunter to automatically find max safe RPS |
| `--hunter-start-rps` | | `int` | `100` | Starting RPS for capacity hunter |
| `--hunter-step-rps` | | `int` | `100` | RPS increase per step for capacity hunter |
| `--hunter-step-duration`| | `duration`| `5s` | Duration of each load step in capacity hunter |
| `--hunter-max-rps` | | `int` | `50000` | Upper bound RPS limit for capacity hunter |
| `--slo-p99` | | `duration` | `50ms` | SLO p99 latency threshold |
| `--slo-error-rate` | | `float` | `0.01` | SLO error rate threshold (e.g. `0.01` for 1%) |
| `--header` | `-H` | `[]string` | `[]` | Custom metadata/headers (`key=value` or `key:value`) |
| `--insecure` | | `bool` | `true` | Use insecure transport (no TLS) |
| `--tls-ca` | | `string` | `""` | Path to custom TLS CA file |
| `--tls-cert` | | `string` | `""` | Path to client certificate file |
| `--tls-key` | | `string` | `""` | Path to client private key file |
| `--tls-server-name` | | `string` | `""` | Custom SNI server name for TLS handshakes |
| `--dry-run` | | `bool` | `false` | Preview request payload and execution plan without sending traffic |
| `--output` | `-o` | `string` | `"console"` | Output format: `console`, `json`, `html` |
| `--html` | | `string` | `""` | Export standalone single-file HTML report to path (e.g. `report.html`)|
| `--tui` | | `bool` | `true` | Enable rich interactive terminal UI dashboard |
| `--force` | | `bool` | `false` | Bypass safety guards for remote targets or extreme concurrency |
| `--pprof` / `--pprof-port` | | `int` | `0` | Enable pprof profiling server on given port (e.g. `6060`) |

---

### `weft controller`
Start the central coordinator node for a distributed Weftloom cluster.

```bash
weft controller [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--listen` | `string` | `":9090"` | TCP address to listen on for control plane and client RPCs |
| `--auth-token` | `string` | `""` | Shared authentication bearer token |
| `--auth-token-file` | `string` | `""` | Path to file containing auth token |
| `--heartbeat-timeout` | `duration` | `5s` | Maximum duration without heartbeat before marking worker dead |
| `--readiness-timeout` | `duration` | `10s` | Timeout waiting for all workers to become ready before aborting job |
| `--start-delay` | `duration` | `1s` | Start delay barrier for synchronized clock execution across workers |
| `--local-worker.enabled` | `bool` | `false` | Run an embedded worker daemon on this controller node (hybrid mode) |
| `--local-worker.max-rps` | `int` | `0` | Local worker maximum RPS limit (`0` = unlimited) |
| `--local-worker.max-senders` | `int32` | `0` | Local worker maximum senders limit |
| `--local-worker.max-inflight`| `int32` | `0` | Local worker maximum inflight limit |
| `--tls-ca` | `string` | `""` | Path to TLS CA certificate file for client authentication |
| `--tls-cert` | `string` | `""` | Path to TLS server certificate file |
| `--tls-key` | `string` | `""` | Path to TLS server private key file |

---

### `weft worker`
Start an execution worker node that connects to a Weftloom controller.

```bash
weft worker [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--controller` | `string` | `"localhost:9090"` | Address of the Weftloom controller node |
| `--worker-id` | `string` | hostname-pid | Unique worker identifier |
| `--auth-token` | `string` | `""` | Shared authentication bearer token |
| `--auth-token-file` | `string` | `""` | Path to file containing auth token |
| `--heartbeat-interval` | `duration` | `2s` | Heartbeat reporting interval |
| `--metrics-window` | `duration` | `1s` | Metrics batch streaming window |
| `--max-rps` | `int` | `0` | Maximum local RPS limit this worker will ever generate |
| `--max-senders` | `int32` | `0` | Maximum local sender goroutines limit |
| `--max-inflight` | `int32` | `0` | Maximum local inflight requests limit |
| `--max-connections` | `int32` | `0` | Maximum local TCP connections limit |
| `--max-streams` | `int32` | `0` | Maximum local HTTP/2 or gRPC multiplexed streams limit |
| `--labels` | `[]string` | `[]` | Node labels as `key=value` pairs (e.g. `--labels dc=eu-west,gpu=false`)|
| `--tls-ca` | `string` | `""` | Path to TLS CA certificate file |
| `--tls-cert` | `string` | `""` | Path to TLS client certificate file |
| `--tls-key` | `string` | `""` | Path to TLS client private key file |

---

### `weft job`
Manage and monitor distributed load testing jobs.

#### Client Connection Flags (Available for all `weft job` commands):
| Flag | Type | Default | Description |
|---|---|---|---|
| `--controller` | `string` | `"localhost:9090"` | Address of the cluster controller |
| `--auth-token` | `string` | `""` | Shared authentication bearer token |
| `--auth-token-file` | `string` | `""` | Path to file containing auth token |
| `--tls-ca` | `string` | `""` | Path to TLS CA certificate file |
| `--tls-cert` | `string` | `""` | Path to TLS client certificate file |
| `--tls-key` | `string` | `""` | Path to TLS client private key file |

#### 1. `weft job submit`
Submit a new load test job to the cluster.

```bash
weft job submit --config <job.yaml> [flags]
```

| Flag | Shorthand | Type | Default | Description |
|---|---|---|---|---|
| `--config` | `-c` | `string` | *(required)* | Path to Weftloom job config YAML |
| `--bundle` | | `string` | `""` | Path to spec bundle file or directory of proto/OpenAPI specs |
| `--allocator` | | `string` | `"equal"` | Allocation algorithm: `equal`, `capacity`, `labels` |
| `--capacity-mode` | | `string` | `"strict"` | Capacity enforcement: `strict`, `best_effort`, `capped` |
| `--target-labels` | | `[]string` | `[]` | Target worker labels filter (e.g. `--target-labels dc=eu-west`) |
| `--watch` | `-w` | `bool` | `false` | Stream real-time progress until the job finishes |

#### 2. `weft job status`
Get the status and aggregated metrics of a job.

```bash
weft job status <job_id>
```

#### 3. `weft job stop`
Stop a running or scheduled job.

```bash
weft job stop <job_id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--reason` | `string` | `"user_requested_stop"` | Reason for stopping the job |

#### 4. `weft job watch`
Watch real-time execution progress of a running job until completion.

```bash
weft job watch <job_id>
```

---

### `weft cluster`
Inspect and monitor Weftloom cluster topology and workers.

#### 1. `weft cluster status`
Display connected workers, hardware limits, active jobs, and total cluster capacity.

```bash
weft cluster status [flags]
```

#### 2. `weft cluster watch`
Watch cluster topology and worker status changes in real time.

```bash
weft cluster watch [flags]
```

---

### `weft inspect`
Inspect API specifications, schemas, methods, parameters, and constraints.

#### 1. `weft inspect proto`
Inspect a `.proto` file or directory:
```bash
weft inspect proto -f <path/to/file.proto>
```
| Flag | Shorthand | Type | Description |
|---|---|---|---|
| `--file` | `-f` | `[]string` | Path to `.proto` file(s) or directory *(required)* |

#### 2. `weft inspect openapi`
Inspect an OpenAPI YAML/JSON file or remote URL:
```bash
weft inspect openapi -f <path/to/openapi.yaml>
```
| Flag | Shorthand | Type | Description |
|---|---|---|---|
| `--file` | `-f` | `[]string` | Path to OpenAPI file or URL *(required)* |

#### 3. `weft inspect ws`
Inspect a WebSocket scenario YAML file:
```bash
weft inspect ws -f <path/to/ws_spec.yaml>
```
| Flag | Shorthand | Type | Description |
|---|---|---|---|
| `--file` | `-f` | `[]string` | Path to WebSocket scenario YAML file *(required)* |

---

### `weft validate`
Validate a specification file or directory without executing network traffic.

```bash
weft validate -f <path/to/spec> [flags]
```

| Flag | Shorthand | Type | Default | Description |
|---|---|---|---|---|
| `--file` | `-f` | `[]string` | `[]` | Path to specification file(s) or directories *(required)* |
| `--type` | `-y` | `string` | `"proto"` | Type of specification: `proto`, `openapi`, `ws` |

---

### `weft version`
Print the Weftloom version, Git commit hash, build date, and Go runtime environment.

```bash
weft version
```

---

### `weft completion`
Generate the autocompletion script for the specified shell:
- `weft completion bash`
- `weft completion zsh`
- `weft completion fish`
- `weft completion powershell`

---