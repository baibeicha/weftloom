# Example 07: Load Profiles (Warmup, Ramp-up, Step, Spike)

Real-world traffic changes over time. Weftloom supports multiple load profile shapes and warmup phases to ensure caches and connections are primed before full-scale measurement begins.

---

## Supported Profile Shapes

- **`constant`**: Default constant RPS throughout the run.
- **`ramp-up`**: Smooth linear increase from initial rate to target RPS.
- **`step`**: Stepped rate increase in discrete increments.
- **`spike`**: Intermittent traffic surges to test burst absorption.

---

## Run with Ramp-Up Profile

```bash
weft run -c examples/07_profiles_and_degradation/profiles.yaml
```

*CLI equivalent:*
```bash
weft run --file examples/07_profiles_and_degradation/order.proto \
  --service order.v1.OrderService \
  --method CreateOrder \
  --target localhost:50051 \
  --rps 300 \
  --concurrency 15 \
  --duration 8s \
  --warmup 2s \
  --profile ramp-up
```

---

## Key Features Demonstrated

1. **`warmup: 2s`**: The server handles warmup traffic without polluting the final statistical report with initial connection setup latency.
2. **`profile: ramp-up`**: Traffic scales up linearly from 0 to 300 RPS, preventing sudden cold-start thundering herd problems.
