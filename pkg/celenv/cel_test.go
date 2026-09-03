package celenv

import (
	"testing"
)

func TestCELEngineBasic(t *testing.T) {
	eng, err := NewEngine()
	if err != nil {
		t.Fatalf("failed to create engine: %v", err)
	}

	state := map[string]interface{}{
		"cart_id": "cart-999",
		"count":   int64(5),
	}
	vars := map[string]interface{}{
		"state": state,
	}

	val, err := eng.Eval("state.cart_id", vars)
	if err != nil {
		t.Fatalf("eval failed: %v", err)
	}
	if val != "cart-999" {
		t.Errorf("expected cart-999, got %v", val)
	}

	val, err = eng.Eval("state.count * 2", vars)
	if err != nil {
		t.Fatalf("eval failed: %v", err)
	}
	if val != int64(10) {
		t.Errorf("expected 10, got %v", val)
	}
}

func TestApplyTemplatesAndExtractCaptures(t *testing.T) {
	eng := DefaultEngine()

	// 1. Capture response to state
	resp := map[string]interface{}{
		"id":   "order-456",
		"item": map[string]interface{}{"sku": "SKU-ABC", "qty": int64(3)},
	}
	captures := map[string]string{
		"order_id": "response.id",
		"item_sku": "response.item.sku",
	}

	state := make(map[string]interface{})
	err := eng.ExtractCaptures(resp, captures, state)
	if err != nil {
		t.Fatalf("ExtractCaptures failed: %v", err)
	}

	if state["order_id"] != "order-456" {
		t.Errorf("expected order-456, got %v", state["order_id"])
	}
	if state["item_sku"] != "SKU-ABC" {
		t.Errorf("expected SKU-ABC, got %v", state["item_sku"])
	}

	// 2. Apply templates to request
	req := map[string]interface{}{
		"existing_field": "foo",
	}
	templates := map[string]string{
		"order_ref":       "state.order_id",
		"shipping.sku":    "state.item_sku",
		"custom_calc":     "'ORDER_' + string(state.order_id)",
	}

	err = eng.ApplyTemplates(req, templates, state)
	if err != nil {
		t.Fatalf("ApplyTemplates failed: %v", err)
	}

	if req["order_ref"] != "order-456" {
		t.Errorf("expected order-456, got %v", req["order_ref"])
	}
	if req["custom_calc"] != "ORDER_order-456" {
		t.Errorf("expected ORDER_order-456, got %v", req["custom_calc"])
	}

	shipMap, ok := req["shipping"].(map[string]interface{})
	if !ok || shipMap["sku"] != "SKU-ABC" {
		t.Errorf("expected nested shipping.sku=SKU-ABC, got %v", req["shipping"])
	}
}
