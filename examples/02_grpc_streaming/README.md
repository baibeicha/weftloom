# Example 02: gRPC Streaming (All 3 Stream Modes + Server Streaming)

Weftloom provides first-class support for HTTP/2 multiplexed gRPC streaming. This example demonstrates **all 3 stream modes** supported by Weftloom, plus **server-streaming**:

---

## 1. Stream Modes Explained

| Stream Mode | Behavior | Use Case |
|---|---|---|
| `ping-pong` | Synchronous request-response over persistent stream. Client sends a message, waits for the server response, and records exact per-message RTT. | Chatbots, RPC-over-stream, financial quotes. |
| `fire-and-forget` | High-throughput outbound streaming. Client pumps messages continuously at target RPS without waiting for server ACKs. | Telemetry ingestion, IoT event streaming, metrics push. |
| `async-duplex` | Full duplex concurrent streaming. Independent goroutines send messages at target RPS while asynchronously reading incoming server messages. | Multiplayer gaming, real-time audio/video negotiation. |

---

## 2. Running Each Mode

Ensure `testserver` is running on `localhost:50051`.

### Mode A: `ping-pong` (Synchronous RTT)
```bash
weft run -c examples/02_grpc_streaming/weft_ping_pong.yaml
```
*CLI equivalent:*
```bash
weft run --file examples/02_grpc_streaming/echo.proto \
  --service echo.v1.EchoService --method StreamEcho \
  --target localhost:50051 --rps 100 --concurrency 5 --duration 5s \
  --stream-mode ping-pong
```

### Mode B: `fire-and-forget` (High-Throughput Ingestion)
```bash
weft run -c examples/02_grpc_streaming/weft_fire_and_forget.yaml
```
*CLI equivalent:*
```bash
weft run --file examples/02_grpc_streaming/echo.proto \
  --service echo.v1.EchoService --method StreamEcho \
  --target localhost:50051 --rps 500 --concurrency 10 --duration 5s \
  --stream-mode fire-and-forget
```

### Mode C: `async-duplex` (Concurrent Full-Duplex)
```bash
weft run -c examples/02_grpc_streaming/weft_async_duplex.yaml
```
*CLI equivalent:*
```bash
weft run --file examples/02_grpc_streaming/echo.proto \
  --service echo.v1.EchoService --method StreamEcho \
  --target localhost:50051 --rps 300 --concurrency 8 --duration 5s \
  --stream-mode async-duplex
```

### Server-Streaming: `StreamOrderEvents`
```bash
weft run -c examples/02_grpc_streaming/weft_server_stream.yaml
```
*CLI equivalent:*
```bash
weft run --file examples/02_grpc_streaming/order.proto \
  --service order.v1.OrderService --method StreamOrderEvents \
  --target localhost:50051 --concurrency 4 --duration 5s
```
