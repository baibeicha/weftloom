# Example 01: gRPC Unary Load Testing

This example demonstrates how Weftloom reads a `.proto` file, parses service and message definitions, automatically generates constraint-compliant payloads, and runs a constant RPS load test against a gRPC unary endpoint (`OrderService.CreateOrder`).

---

## Prerequisites

Start the Weftloom test server in a separate terminal:
```bash
weftserver
# or
./bin/testserver.exe
```

---

## Run the Load Test

Run using the configuration file:
```bash
weft run -c examples/01_grpc_unary/weft.yaml
```

Or run directly via CLI flags:
```bash
weft run --file examples/01_grpc_unary/order.proto \
  --service order.v1.OrderService \
  --method CreateOrder \
  --target localhost:50051 \
  --rps 150 \
  --concurrency 10 \
  --duration 5s \
  --seed 42
```

---

## What Happens

1. **Automatic Payload Generation**: Weftloom inspects `CreateOrderRequest`, generates realistic values for `user_id`, repeated `OrderItem` items (`product_id`, `quantity`, `price`), and `notes`.
2. **Deterministic Seed**: The `--seed 42` flag guarantees that every run generates the exact same sequence of test inputs.
3. **Microsecond Latency Precision**: Metrics calculate Coordinated Omission corrected latency (`P50`, `P90`, `P99`) alongside raw network latency.
