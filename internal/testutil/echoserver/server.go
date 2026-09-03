package echoserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/baibeicha/weftloom/internal/testutil/echoserver/pb"
)

// Shared in-memory store
var GlobalOrderStore = NewOrderStore()

type echoServerImpl struct {
	pb.UnimplementedEchoServiceServer
}

func (s *echoServerImpl) Echo(ctx context.Context, req *pb.EchoRequest) (*pb.EchoResponse, error) {
	return &pb.EchoResponse{
		Id:    req.Id,
		Text:  req.Text + " (echo)",
		Count: req.Count + 1,
	}, nil
}

func (s *echoServerImpl) StreamEcho(stream grpc.BidiStreamingServer[pb.EchoRequest, pb.EchoResponse]) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		resp := &pb.EchoResponse{
			Id:    req.Id,
			Text:  req.Text + " (stream echo)",
			Count: req.Count + 1,
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

type orderServerImpl struct {
	pb.UnimplementedOrderServiceServer
	store *OrderStore
}

func (s *orderServerImpl) CreateOrder(ctx context.Context, req *pb.CreateOrderRequest) (*pb.OrderResponse, error) {
	if req.UserId == "" {
		req.UserId = "user-default"
	}
	resp := s.store.Create(req.UserId, req.Items, req.Notes)
	return resp, nil
}

func (s *orderServerImpl) GetOrder(ctx context.Context, req *pb.GetOrderRequest) (*pb.OrderResponse, error) {
	order, found := s.store.Get(req.Id)
	if !found {
		return nil, status.Errorf(codes.NotFound, "order with id '%s' not found", req.Id)
	}
	return order, nil
}

func (s *orderServerImpl) UpdateOrderStatus(ctx context.Context, req *pb.UpdateOrderStatusRequest) (*pb.OrderResponse, error) {
	order, found := s.store.UpdateStatus(req.Id, req.Status)
	if !found {
		return nil, status.Errorf(codes.NotFound, "order with id '%s' not found", req.Id)
	}
	return order, nil
}

func (s *orderServerImpl) ListOrders(ctx context.Context, req *pb.ListOrdersRequest) (*pb.ListOrdersResponse, error) {
	orders := s.store.List(req.UserId, req.Status, int(req.Limit))
	return &pb.ListOrdersResponse{
		Orders: orders,
		Total:  int32(len(orders)),
	}, nil
}

func (s *orderServerImpl) StreamOrderEvents(req *pb.StreamOrderEventsRequest, stream grpc.ServerStreamingServer[pb.OrderEvent]) error {
	orderID := req.OrderId
	if orderID == "" {
		orderID = "order-stream"
	}

	statuses := []string{"PENDING", "PROCESSING", "PAID", "DISPATCHED", "DELIVERED"}
	for i := 0; i < len(statuses); i++ {
		select {
		case <-stream.Context().Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}

		oldSt := "NEW"
		if i > 0 {
			oldSt = statuses[i-1]
		}
		newSt := statuses[i]

		evt := &pb.OrderEvent{
			OrderId:   orderID,
			EventType: "STATUS_CHANGED",
			OldStatus: oldSt,
			NewStatus: newSt,
			Timestamp: time.Now().Unix(),
		}
		if err := stream.Send(evt); err != nil {
			return err
		}
	}
	return nil
}

// StartTestServer starts a gRPC server on the given address supporting both EchoService and OrderService.
func StartTestServer(addr string) (net.Listener, *grpc.Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to listen: %w", err)
	}

	s := grpc.NewServer()
	pb.RegisterEchoServiceServer(s, &echoServerImpl{})
	pb.RegisterOrderServiceServer(s, &orderServerImpl{store: GlobalOrderStore})

	go func() {
		if err := s.Serve(lis); err != nil && err != grpc.ErrServerStopped {
			fmt.Printf("Test gRPC server exited with error: %v\n", err)
		}
	}()

	return lis, s, nil
}

// StartHTTPTestServer starts an HTTP/REST and WebSocket server with in-memory order CRUD and fault injection.
func StartHTTPTestServer(addr string) (*http.Server, error) {
	mux := http.NewServeMux()

	// 1. Echo endpoint
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		if checkFaultInjection(w, r) {
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.Copy(w, r.Body)
		_ = r.Body.Close()
	})

	// 2. Orders Collection: POST /api/v1/orders & GET /api/v1/orders
	mux.HandleFunc("/api/v1/orders", func(w http.ResponseWriter, r *http.Request) {
		if checkFaultInjection(w, r) {
			return
		}
		w.Header().Set("Content-Type", "application/json")

		switch r.Method {
		case http.MethodPost:
			var req struct {
				UserID string          `json:"user_id"`
				Items  []*pb.OrderItem `json:"items"`
				Notes  string          `json:"notes"`
			}
			body, err := io.ReadAll(r.Body)
			if err == nil && len(body) > 0 {
				_ = json.Unmarshal(body, &req)
			}
			if req.UserID == "" {
				req.UserID = "user-http"
			}
			created := GlobalOrderStore.Create(req.UserID, req.Items, req.Notes)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(created)

		case http.MethodGet:
			userID := r.URL.Query().Get("user_id")
			st := r.URL.Query().Get("status")
			limitStr := r.URL.Query().Get("limit")
			limit := 20
			if limitStr != "" {
				if l, err := strconv.Atoi(limitStr); err == nil {
					limit = l
				}
			}
			list := GlobalOrderStore.List(userID, st, limit)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"orders": list,
				"total":  len(list),
			})

		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// 3. Single Order: GET, PUT status, DELETE /api/v1/orders/
	mux.HandleFunc("/api/v1/orders/", func(w http.ResponseWriter, r *http.Request) {
		if checkFaultInjection(w, r) {
			return
		}
		w.Header().Set("Content-Type", "application/json")

		// Extract path: /api/v1/orders/{id} or /api/v1/orders/{id}/status
		subPath := strings.TrimPrefix(r.URL.Path, "/api/v1/orders/")
		parts := strings.Split(subPath, "/")
		if len(parts) == 0 || parts[0] == "" {
			http.Error(w, `{"error":"missing order id"}`, http.StatusBadRequest)
			return
		}
		orderID := parts[0]

		if len(parts) == 2 && parts[1] == "status" {
			// PUT /api/v1/orders/{id}/status
			if r.Method != http.MethodPut && r.Method != http.MethodPost {
				http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
				return
			}
			var stReq struct {
				Status string `json:"status"`
			}
			_ = json.NewDecoder(r.Body).Decode(&stReq)
			if stReq.Status == "" {
				stReq.Status = "PAID"
			}
			updated, ok := GlobalOrderStore.UpdateStatus(orderID, stReq.Status)
			if !ok {
				http.Error(w, `{"error":"order not found"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(updated)
			return
		}

		switch r.Method {
		case http.MethodGet:
			order, ok := GlobalOrderStore.Get(orderID)
			if !ok {
				http.Error(w, `{"error":"order not found"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(order)

		case http.MethodDelete:
			deleted := GlobalOrderStore.Delete(orderID)
			if !deleted {
				http.Error(w, `{"error":"order not found"}`, http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNoContent)

		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// 4. WebSocket Upgrader
	var upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	// /ws: Supports ping-pong, fire-and-forget, and async duplex
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		var sendMu sync.Mutex
		for {
			mt, message, err := conn.ReadMessage()
			if err != nil {
				break
			}
			// Echo back
			sendMu.Lock()
			err = conn.WriteMessage(mt, message)
			sendMu.Unlock()
			if err != nil {
				break
			}
		}
	})

	// /ws/orders: Broadcasts order events
	mux.HandleFunc("/ws/orders", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()

		for i := 0; i < 20; i++ {
			<-ticker.C
			evt := map[string]interface{}{
				"event":     "ORDER_UPDATE",
				"order_id":  fmt.Sprintf("order-%d", i),
				"status":    "PAID",
				"timestamp": time.Now().Unix(),
			}
			data, _ := json.Marshal(evt)
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				break
			}
		}
	})

	srv := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("HTTP server error: %v\n", err)
		}
	}()

	return srv, nil
}

func checkFaultInjection(w http.ResponseWriter, r *http.Request) bool {
	// 1. Latency injection: ?delay=50ms or X-Inject-Delay: 50ms
	delayStr := r.URL.Query().Get("delay")
	if delayStr == "" {
		delayStr = r.Header.Get("X-Inject-Delay")
	}
	if delayStr != "" {
		if d, err := time.ParseDuration(delayStr); err == nil {
			time.Sleep(d)
		}
	}

	// 2. Error injection: ?error=500 or X-Inject-Error: 500
	errStr := r.URL.Query().Get("error")
	if errStr == "" {
		errStr = r.Header.Get("X-Inject-Error")
	}
	if errStr != "" {
		if code, err := strconv.Atoi(errStr); err == nil && code >= 400 && code < 600 {
			http.Error(w, fmt.Sprintf(`{"injected_error": %d}`, code), code)
			return true
		}
	}
	return false
}
