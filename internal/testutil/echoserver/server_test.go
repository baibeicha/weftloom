package echoserver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/baibeicha/weftloom/internal/testutil/echoserver/pb"
)

func TestOrderStore_CRUD(t *testing.T) {
	store := NewOrderStore()

	// 1. Create
	items := []*pb.OrderItem{
		{ProductId: "p1", Name: "Laptop", Quantity: 1, Price: 999.99},
		{ProductId: "p2", Name: "Mouse", Quantity: 2, Price: 25.00},
	}
	order := store.Create("user-1", items, "Handle with care")
	if order.Id == "" {
		t.Fatal("expected non-empty order ID")
	}
	if order.Status != "PENDING" {
		t.Fatalf("expected status PENDING, got %s", order.Status)
	}
	if order.TotalPrice != 1049.99 {
		t.Fatalf("expected total 1049.99, got %f", order.TotalPrice)
	}

	// 2. Get
	fetched, found := store.Get(order.Id)
	if !found || fetched.Id != order.Id {
		t.Fatalf("expected order %s to be found", order.Id)
	}

	// 3. Update Status
	updated, ok := store.UpdateStatus(order.Id, "PAID")
	if !ok || updated.Status != "PAID" {
		t.Fatalf("expected status PAID, got %v", updated)
	}

	// 4. List
	list := store.List("user-1", "PAID", 10)
	if len(list) != 1 {
		t.Fatalf("expected 1 order in list, got %d", len(list))
	}

	// 5. Delete
	if !store.Delete(order.Id) {
		t.Fatal("expected delete to succeed")
	}
	_, foundAfterDelete := store.Get(order.Id)
	if foundAfterDelete {
		t.Fatal("expected order to be deleted")
	}
}

func TestServer_GRPCAndHTTPIntegration(t *testing.T) {
	grpcAddr := "localhost:50151"
	httpAddr := "localhost:8180"

	lis, grpcSrv, err := StartTestServer(grpcAddr)
	if err != nil {
		t.Fatalf("failed to start gRPC test server: %v", err)
	}
	defer func() {
		grpcSrv.Stop()
		_ = lis.Close()
	}()

	httpSrv, err := StartHTTPTestServer(httpAddr)
	if err != nil {
		t.Fatalf("failed to start HTTP test server: %v", err)
	}
	defer httpSrv.Close()

	time.Sleep(100 * time.Millisecond)

	// Test gRPC
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to connect to gRPC: %v", err)
	}
	defer conn.Close()

	orderClient := pb.NewOrderServiceClient(conn)
	createResp, err := orderClient.CreateOrder(context.Background(), &pb.CreateOrderRequest{
		UserId: "test-user-grpc",
		Items: []*pb.OrderItem{
			{ProductId: "item-1", Quantity: 2, Price: 10.5},
		},
	})
	if err != nil {
		t.Fatalf("gRPC CreateOrder failed: %v", err)
	}
	if createResp.Id == "" {
		t.Fatal("expected order ID from gRPC")
	}

	getResp, err := orderClient.GetOrder(context.Background(), &pb.GetOrderRequest{Id: createResp.Id})
	if err != nil || getResp.Id != createResp.Id {
		t.Fatalf("gRPC GetOrder failed: %v", err)
	}

	// Test HTTP REST
	client := &http.Client{Timeout: 3 * time.Second}

	// POST /api/v1/orders
	reqBody, _ := json.Marshal(map[string]interface{}{
		"user_id": "test-user-http",
		"items": []map[string]interface{}{
			{"product_id": "http-item", "quantity": 1, "price": 50.0},
		},
	})
	resp, err := client.Post("http://"+httpAddr+"/api/v1/orders", "application/json", bytes.NewReader(reqBody))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("HTTP POST /api/v1/orders failed: status=%v, err=%v", resp.StatusCode, err)
	}
	var createdOrder pb.OrderResponse
	_ = json.NewDecoder(resp.Body).Decode(&createdOrder)
	_ = resp.Body.Close()

	if createdOrder.Id == "" {
		t.Fatal("expected created order ID")
	}

	// GET /api/v1/orders/{id}
	getURL := fmt.Sprintf("http://%s/api/v1/orders/%s", httpAddr, createdOrder.Id)
	resp, err = client.Get(getURL)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP GET order failed: status=%v, err=%v", resp.StatusCode, err)
	}
	_ = resp.Body.Close()

	// Test Fault Injection: Error injection
	errURL := fmt.Sprintf("http://%s/api/v1/orders?error=503", httpAddr)
	resp, err = client.Get(errURL)
	if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 from fault injection, got %v", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// Test WebSocket
	wsURL := fmt.Sprintf("ws://%s/ws", httpAddr)
	wsConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("failed to dial websocket: %v", err)
	}
	defer wsConn.Close()

	if err := wsConn.WriteMessage(websocket.TextMessage, []byte("hello-ws")); err != nil {
		t.Fatalf("failed to write ws message: %v", err)
	}
	_, msg, err := wsConn.ReadMessage()
	if err != nil || string(msg) != "hello-ws" {
		t.Fatalf("expected ws echo 'hello-ws', got '%s', err=%v", string(msg), err)
	}
}
