# Example 04: WebSocket Load Testing (All 3 Stream Modes)

This example demonstrates high-performance load testing of WebSocket endpoints (`ws://localhost:8080/ws`) across all 3 streaming modes.

---

## 1. Stream Modes for WebSocket

- **`ping-pong`**: The client sends a frame and waits for the server response, measuring round-trip message latency.
- **`fire-and-forget`**: The client sends frames continuously at target rate without reading incoming messages.
- **`async-duplex`**: Concurrently pumps outbound frames while an asynchronous listener reads and counts incoming server frames.

---

## 2. Run the Tests

Ensure `testserver` is running on `localhost:8080`.

### Mode A: `ping-pong`
```bash
weft run -c examples/04_websocket/weft_ping_pong.yaml
```

### Mode B: `fire-and-forget`
```bash
weft run -c examples/04_websocket/weft_fire_and_forget.yaml
```

### Mode C: `async-duplex`
```bash
weft run -c examples/04_websocket/weft_async_duplex.yaml
```
