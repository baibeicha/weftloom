# Example 06: Hunter Mode (Automated Capacity & Breaking Point Search)

Instead of guessing what RPS your service can handle, **Hunter Mode** systematically steps up the load rate until an SLO threshold is breached, pinpointing your maximum sustainable capacity.

---

## SLO Rules

In `hunter.yaml`:
- Start at **200 RPS**
- Increment by **+200 RPS** every 1 second
- Upper bound: **5,000 RPS**
- **SLO Breach Thresholds**:
  - `latency_p99`: Must stay below **30ms**
  - `error_rate`: Must stay below **1.0%**

---

## Run Hunter Mode

```bash
weft run -c examples/06_hunter_capacity/hunter.yaml
```

---

## Output

When an SLO is exceeded, Hunter Mode automatically stops the run, identifies the exact step and rate that caused the breach, and outputs the highest stable RPS achieved without violating SLO requirements.
