# Example 09: Spec Inspection & Dry-Run Validation

Before sending traffic to a cluster or server, Weftloom allows you to inspect services, RPCs, parameters, and schemas, as well as validate contract syntax and configuration validity without firing a single network packet.

---

## 1. Inspecting Contracts (`weft inspect`)

Inspect a `.proto` file to see services, methods, input/output types, and streaming attributes:
```bash
weft inspect --file examples/09_inspect_and_validate/order.proto
```

Inspect an OpenAPI file:
```bash
weft inspect --file examples/09_inspect_and_validate/openapi.yaml
```

Output format options:
- Human-readable summary table (default)
- Machine-readable JSON: `--output json`

---

## 2. Validating Contracts (`weft validate`)

Verify that your schema files have no syntax errors, missing imports, or unsupported types:
```bash
weft validate --file examples/09_inspect_and_validate/order.proto
weft validate --file examples/09_inspect_and_validate/openapi.yaml
```

If everything is valid, Weftloom exits with code 0 and prints confirmation. If errors are present, detailed diagnostic messages with file positions are displayed.
