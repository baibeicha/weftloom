# Example 08: Distributed Clustering (Controller + Workers + Live Watch)

Weftloom scales horizontally across clusters of independent worker nodes coordinated by a central controller over high-speed gRPC control streams.

---

## 1. Quick One-Script Execution

- On Windows:
  ```cmd
  cd examples/08_distributed_cluster
  run_cluster.bat
  ```
- On Linux / macOS:
  ```bash
  cd examples/08_distributed_cluster
  chmod +x run_cluster.sh && ./run_cluster.sh
  ```

---

## 2. Step-by-Step Manual Walkthrough

### Step 1: Start the Controller
```bash
weft controller --listen :9090
```

### Step 2: Start 2 Distributed Workers
In terminal 2:
```bash
weft worker --controller localhost:9090 --worker-id worker-node-1 --max-rps 500 --labels dc=eu-west,zone=a
```
In terminal 3:
```bash
weft worker --controller localhost:9090 --worker-id worker-node-2 --max-rps 500 --labels dc=eu-west,zone=b
```

### Step 3: Inspect Connected Workers
```bash
weft cluster status --controller localhost:9090
```
Outputs:
```
========================================================================================
 Weftloom Cluster Overview
========================================================================================
 Active Workers:          2
 Total Capacity (RPS):    1000
 Active Jobs:             0

Worker ID      State  Addr  OS/Arch       CPUs  Max RPS  Queue  Lag  Active Job  Heartbeat
worker-node-1  READY  ...   windows/amd64 16    500      0      0ms  -           200ms ago
worker-node-2  READY  ...   windows/amd64 16    500      0      0ms  -           150ms ago
========================================================================================
```

### Step 4: Submit Job with Spec Bundling & Live Watch
```bash
weft job submit --config examples/08_distributed_cluster/cluster_job.yaml \
  --bundle examples/08_distributed_cluster/order.proto \
  --controller localhost:9090 \
  --watch
```

---

## What Happens Behind the Scenes

1. **Spec Packaging**: The client packs `order.proto` into a SHA-256 validated bundle and sends it with the job specification to the controller.
2. **Dynamic Allocation**: The controller's allocator divides the requested 400 RPS evenly (200 RPS each) between `worker-node-1` and `worker-node-2`.
3. **Timed Synchronized Start Barrier**: The controller sends `PrepareAssignment` to both workers. Once both report `READY`, the controller broadcasts `StartJob` with a microsecond-synchronized start barrier timestamp.
4. **Windowed Metrics Streaming**: Both workers execute local load generation and stream windowed metric batches containing lossless HDR histograms back to the controller, which aggregates them in real-time.
5. **Terminal Watch**: The client renders live terminal progress updates until the job reaches `COMPLETED`.
