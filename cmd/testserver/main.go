package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/baibeicha/weftloom/internal/testutil/echoserver"
)

func main() {
	grpcAddr := flag.String("grpc-addr", "localhost:50051", "TCP address for gRPC server")
	httpAddr := flag.String("http-addr", "localhost:8080", "TCP address for HTTP REST & WebSocket server")
	flag.Parse()

	fmt.Println("=================================================================")
	fmt.Println("   WEFTLOOM MOCK TEST SERVER (gRPC + REST + WebSocket)           ")
	fmt.Println("=================================================================")
	fmt.Printf(" [gRPC]      Listening on %s\n", *grpcAddr)
	fmt.Println("             - EchoService:        Echo, StreamEcho (bidi stream)")
	fmt.Println("             - OrderService:       CreateOrder, GetOrder, UpdateOrderStatus,")
	fmt.Println("                                   ListOrders, StreamOrderEvents")
	fmt.Println()
	fmt.Printf(" [HTTP REST] Listening on http://%s\n", *httpAddr)
	fmt.Println("             - POST   /echo")
	fmt.Println("             - POST   /api/v1/orders")
	fmt.Println("             - GET    /api/v1/orders/{id}")
	fmt.Println("             - PUT    /api/v1/orders/{id}/status")
	fmt.Println("             - GET    /api/v1/orders?status=PENDING&limit=10")
	fmt.Println("             - DELETE /api/v1/orders/{id}")
	fmt.Println("             (Fault injection: ?delay=50ms, ?error=500, X-Inject-Delay, X-Inject-Error)")
	fmt.Println()
	fmt.Printf(" [WebSocket] Listening on ws://%s\n", *httpAddr)
	fmt.Println("             - ws://localhost:8080/ws        (Ping-Pong, Fire-and-Forget, Async-Duplex)")
	fmt.Println("             - ws://localhost:8080/ws/orders (Live order events stream)")
	fmt.Println("=================================================================")

	lis, grpcServer, err := echoserver.StartTestServer(*grpcAddr)
	if err != nil {
		fmt.Printf("Failed to start gRPC server: %v\n", err)
		os.Exit(1)
	}

	httpServer, err := echoserver.StartHTTPTestServer(*httpAddr)
	if err != nil {
		fmt.Printf("Failed to start HTTP server: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Ready for load testing. Press Ctrl+C to stop.")

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c

	fmt.Println("\nShutting down test servers...")
	grpcServer.Stop()
	_ = lis.Close()
	_ = httpServer.Close()
	fmt.Println("Test servers stopped.")
}
