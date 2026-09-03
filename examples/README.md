# Weftloom Showcase & Examples Gallery

Welcome to the Weftloom examples gallery! This directory contains 10 comprehensive, ready-to-run demonstration suites covering every capability of Weftloom.

---

## Quick Start: Launch the Mock Server

All examples run against the included high-performance test server (`gRPC` on `:50051`, `HTTP REST & WebSocket` on `:8080`).

Start it in a dedicated terminal:
```bash
./bin/testserver.exe
# Or compile and run with Go:
go run ./cmd/testserver
```

---

## Examples Directory Overview

| # | Example Directory | Protocol / Feature | Description |
|---|---|---|---|
| **01** | [`01_grpc_unary/`](./01_grpc_unary/) | gRPC Unary | Automatic payload generation from `.proto`, constraint enforcement, deterministic `--seed`, microsecond HDR latency percentiles. |
| **02** | [`02_grpc_streaming/`](./02_grpc_streaming/) | gRPC Streaming | **All 3 stream modes**: `ping-pong` (RTT sync), `fire-and-forget` (high-throughput push), `async-duplex` (concurrent full-duplex), plus server-streaming. |
| **03** | [`03_openapi_rest/`](./03_openapi_rest/) | OpenAPI 3.0 / REST | Load testing REST APIs with path parameters, query filters, and JSON request bodies directly from `openapi.yaml`. |
| **04** | [`04_websocket/`](./04_websocket/) | WebSocket | Persistent WebSocket load generation across `ping-pong`, `fire-and-forget`, and `async-duplex` framing modes. |
| **05** | [`05_scenarios_chaining/`](./05_scenarios_chaining/) | Multi-Step Scenarios | Real-world customer lifecycle: `CreateOrder` $\to$ capture `id` $\to$ `GetOrder` $\to$ `UpdateOrderStatus` to `PAID` via dynamic CEL state injection. |
| **06** | [`06_hunter_capacity/`](./06_hunter_capacity/) | Hunter Mode | Automated capacity search: steps up rate until SLO thresholds (`p99 < 30ms`, `errors < 1%`) are breached to find the breaking point. |
| **07** | [`07_profiles_and_degradation/`](./07_profiles_and_degradation/) | Profiles & Degrader | Warmup phase, linear `ramp-up` profile, and dynamic Adaptive Degrader throttling during latency spikes. |
| **08** | [`08_distributed_cluster/`](./08_distributed_cluster/) | Distributed Clustering | Central `Controller` + multiple `Workers` with local limits, spec bundling, synchronized start barriers, and real-time live watch. |
| **09** | [`09_inspect_and_validate/`](./09_inspect_and_validate/) | Inspection & Validation | Introspecting contracts via `weft inspect` and running dry-run syntax/constraint verification via `weft validate`. |
| **10** | [`10_html_reporting/`](./10_html_reporting/) | HTML & JSON Reporting | Exporting standalone interactive HTML dashboard reports and CI/CD-friendly JSON summaries. |

---

## 1-Minute Cheat Sheet

Once `testserver` is running, try any of the following commands:

```bash
# 1. Basic gRPC Unary
weft run -C examples/01_grpc_unary/weft.yaml

# 2. gRPC Streaming (Ping-Pong)
weft run -C examples/02_grpc_streaming/weft_ping_pong.yaml

# 3. gRPC Streaming (Fire-and-Forget)
weft run -C examples/02_grpc_streaming/weft_fire_and_forget.yaml

# 4. gRPC Streaming (Async-Duplex)
weft run -C examples/02_grpc_streaming/weft_async_duplex.yaml

# 5. OpenAPI REST
weft run -C examples/03_openapi_rest/weft.yaml

# 6. WebSocket
weft run -C examples/04_websocket/weft_ping_pong.yaml

# 7. Stateful Chained Scenario
weft run -C examples/05_scenarios_chaining/ecommerce_flow.yaml

# 8. Capacity Hunter Mode
weft run -C examples/06_hunter_capacity/hunter.yaml

# 9. Ramp-Up Profile
weft run -C examples/07_profiles_and_degradation/profiles.yaml

# 10. Interactive HTML Report
weft run -C examples/10_html_reporting/weft.yaml
```
