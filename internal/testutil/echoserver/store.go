package echoserver

import (
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/baibeicha/weftloom/internal/testutil/echoserver/pb"
)

// OrderStore is a thread-safe in-memory storage for orders.
type OrderStore struct {
	mu     sync.RWMutex
	orders map[string]*pb.OrderResponse
}

// NewOrderStore initializes a new OrderStore.
func NewOrderStore() *OrderStore {
	return &OrderStore{
		orders: make(map[string]*pb.OrderResponse),
	}
}

// Create stores a new order with a generated UUID and PENDING status.
func (s *OrderStore) Create(userID string, items []*pb.OrderItem, notes string) *pb.OrderResponse {
	s.mu.Lock()
	defer s.mu.Unlock()

	id := uuid.NewString()
	var total float64
	for _, it := range items {
		total += float64(it.Quantity) * it.Price
	}
	if total == 0 {
		total = 19.99
	}
	now := time.Now().Unix()
	resp := &pb.OrderResponse{
		Id:         id,
		UserId:     userID,
		Items:      items,
		TotalPrice: total,
		Status:     "PENDING",
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	s.orders[id] = resp
	return cloneOrder(resp)
}

// Get retrieves an order by its ID.
func (s *OrderStore) Get(id string) (*pb.OrderResponse, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	order, ok := s.orders[id]
	if !ok {
		return nil, false
	}
	return cloneOrder(order), true
}

// UpdateStatus updates the order status.
func (s *OrderStore) UpdateStatus(id, status string) (*pb.OrderResponse, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	order, ok := s.orders[id]
	if !ok {
		return nil, false
	}
	order.Status = status
	order.UpdatedAt = time.Now().Unix()
	return cloneOrder(order), true
}

// List returns a list of orders matching filters.
func (s *OrderStore) List(userID, status string, limit int) []*pb.OrderResponse {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if limit <= 0 {
		limit = 50
	}
	var res []*pb.OrderResponse
	for _, o := range s.orders {
		if userID != "" && o.UserId != userID {
			continue
		}
		if status != "" && o.Status != status {
			continue
		}
		res = append(res, cloneOrder(o))
		if len(res) >= limit {
			break
		}
	}
	return res
}

// Delete removes an order from the store.
func (s *OrderStore) Delete(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.orders[id]; ok {
		delete(s.orders, id)
		return true
	}
	return false
}

func cloneOrder(src *pb.OrderResponse) *pb.OrderResponse {
	if src == nil {
		return nil
	}
	items := make([]*pb.OrderItem, len(src.Items))
	for i, it := range src.Items {
		items[i] = &pb.OrderItem{
			ProductId: it.ProductId,
			Name:      it.Name,
			Quantity:  it.Quantity,
			Price:     it.Price,
		}
	}
	return &pb.OrderResponse{
		Id:         src.Id,
		UserId:     src.UserId,
		Items:      items,
		TotalPrice: src.TotalPrice,
		Status:     src.Status,
		CreatedAt:  src.CreatedAt,
		UpdatedAt:  src.UpdatedAt,
	}
}
