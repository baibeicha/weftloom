# Example 05: Multi-Step Scenario Chaining with CEL State Injection

Real user traffic is rarely a storm of isolated calls to a single endpoint. Weftloom supports multi-step scenarios where outputs from earlier steps are captured, transformed using CEL expressions, and injected into subsequent steps.

---

## The Scenario Flow

```mermaid
sequenceDiagram
    participant Weft as Weftloom Runner
    participant Srv as Test Server
    Weft->>Srv: Step 1: CreateOrder (generates user & items)
    Srv-->>Weft: 200 OK (id = "abc-123", status = "PENDING")
    Note over Weft: Captures: created_order_id = response.id
    Weft->>Srv: Step 2: GetOrder (id = state.created_order_id)
    Srv-->>Weft: 200 OK (order details)
    Weft->>Srv: Step 3: UpdateOrderStatus (id = state.created_order_id, status = "PAID")
    Srv-->>Weft: 200 OK (status updated)
    Weft->>Srv: Step 4: ListOrders (verifies presence)
    Srv-->>Weft: 200 OK (order list)
```

---

## Run the Scenario

```bash
weft run -c examples/05_scenarios_chaining/ecommerce_flow.yaml
```

---

## Key Features Demonstrated

1. **`captures`**: Extracts variables from JSON or protobuf response fields (e.g. `response.id`).
2. **`templates`**: Evaluates CEL expressions at runtime to substitute variables into the next request payload (e.g. `id: state.created_order_id`).
3. **End-to-End State Machine**: Simulates realistic full-lifecycle customer workflows across multiple RPCs.
