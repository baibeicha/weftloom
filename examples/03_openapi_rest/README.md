# Example 03: OpenAPI / REST API Load Testing

This example demonstrates Weftloom's native ability to parse OpenAPI 3.0 specifications (`openapi.yaml` / JSON), resolve JSON schemas, validate constraints, and run high-concurrency HTTP/1.1 and HTTP/2 REST load tests.

---

## Prerequisites

Start the Weftloom test server in a separate terminal:
```bash
weftserver
# or
./bin/testserver.exe
```

The test server exposes HTTP endpoints on `http://localhost:8080`.

---

## Run the Load Test

```bash
weft run -c examples/03_openapi_rest/weft.yaml
```

*CLI equivalent:*
```bash
weft run --file examples/03_openapi_rest/openapi.yaml \
  --service "DefaultService" \
  --method createOrder \
  --target http://localhost:8080 \
  --rps 120 \
  --concurrency 10 \
  --duration 5s
```

---

## Key Features Demonstrated

1. **OpenAPI 3.0 Contract Parser**: Weftloom reads schema definitions, `$ref` pointers, and requestBody structures directly from `openapi.yaml`.
2. **Schema-Aware Payload Generation**: Dynamically creates valid JSON bodies conforming to schema rules (`user_id`, `items`, `quantity`, `price`).
3. **HTTP Status Codes Tracking**: Metrics record status code distributions (2xx, 4xx, 5xx) alongside latency percentiles.
