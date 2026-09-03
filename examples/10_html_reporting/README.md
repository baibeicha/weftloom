# Example 10: HTML Reporting & JSON Export

Weftloom generates standalone, single-file HTML reports containing interactive latency percentile graphs, status distributions, and summary tables, with zero external dependencies.

---

## 1. Generating an HTML Report

Run using `weft.yaml`:
```bash
weft run -c examples/10_html_reporting/weft.yaml
```

*CLI equivalent:*
```bash
weft run --file examples/10_html_reporting/order.proto \
  --service order.v1.OrderService \
  --method CreateOrder \
  --target localhost:50051 \
  --rps 200 \
  --concurrency 10 \
  --duration 5s \
  --html report.html
```

When finished, open `report.html` in any web browser to view the interactive report.

---

## 2. Exporting Machine-Readable JSON

To integrate into CI/CD pipelines or automated regression checking:
```bash
weft run -c examples/10_html_reporting/weft.yaml -o json > summary.json
```
The JSON report includes all statistical counters, HDR percentiles, and per-endpoint breakdowns.
