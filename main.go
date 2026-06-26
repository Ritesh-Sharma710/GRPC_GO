package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Ritesh-Sharma710/go_grpc/invoicer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// BackendServer represents a single gRPC backend server instance.
type BackendServer struct {
	invoicer.UnimplementedInvoicerServer
	id   int
	port string
}

// Create implements the Invoicer service Create method.
func (s *BackendServer) Create(ctx context.Context, req *invoicer.CreateRequest) (*invoicer.CreateResponse, error) {
	log.Printf("[Backend %d (Port: %s)] Received Create invoice request from %q to %q for amount %d %s",
		s.id, s.port, req.From, req.To, req.Amount.Amount, req.Amount.Currency)

	// Construct a dummy PDF and DOC response showcasing which backend processed it
	pdf := []byte(fmt.Sprintf("Invoice PDF processed by Backend %d on port %s", s.id, s.port))
	doc := []byte(fmt.Sprintf("Invoice DOC processed by Backend %d on port %s", s.id, s.port))

	return &invoicer.CreateResponse{
		Pdf: pdf,
		Doc: doc,
	}, nil
}

// RoundRobinBalancer is a custom gRPC load balancer that routes requests
// to backends in a round-robin fashion.
type RoundRobinBalancer struct {
	invoicer.UnimplementedInvoicerServer
	backends     []invoicer.InvoicerClient
	backendAddrs []string
	counter      uint64
}

// NewRoundRobinBalancer creates a new load balancer and connects to all backends.
func NewRoundRobinBalancer(addrs []string) (*RoundRobinBalancer, error) {
	var clients []invoicer.InvoicerClient
	for _, addr := range addrs {
		conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, fmt.Errorf("failed to dial backend %s: %w", addr, err)
		}
		clients = append(clients, invoicer.NewInvoicerClient(conn))
	}
	return &RoundRobinBalancer{
		backends:     clients,
		backendAddrs: addrs,
	}, nil
}

// Create intercepts requests and forwards them using a round-robin scheduling algorithm.
func (lb *RoundRobinBalancer) Create(ctx context.Context, req *invoicer.CreateRequest) (*invoicer.CreateResponse, error) {
	if len(lb.backends) == 0 {
		return nil, status.Error(codes.Unavailable, "no backends available in the load balancer pool")
	}

	// Atomically increment and get the current index
	idx := atomic.AddUint64(&lb.counter, 1) - 1
	backendIdx := idx % uint64(len(lb.backends))

	targetAddr := lb.backendAddrs[backendIdx]
	log.Printf("[LoadBalancer] Forwarding request (Total requests: %d) to Backend %d (%s)",
		idx+1, backendIdx, targetAddr)

	return lb.backends[backendIdx].Create(ctx, req)
}

func main() {
	mode := flag.String("mode", "demo", "Operation mode: demo, backend, lb, client")
	port := flag.String("port", "50051", "Port to listen on (used for backend and lb modes)")
	id := flag.Int("id", 1, "ID of the backend server (used for backend mode)")
	backendsStr := flag.String("backends", "localhost:50051,localhost:50052,localhost:50053", "Comma-separated backend addresses (used for lb mode)")
	lbAddr := flag.String("lb", "localhost:50050", "Load balancer address (used for client mode)")

	flag.Parse()

	switch *mode {
	case "demo":
		runDemo()
	case "backend":
		runBackendServer(*id, *port)
	case "lb":
		runLoadBalancerServer(*port, strings.Split(*backendsStr, ","))
	case "client":
		runClient(*lbAddr)
	default:
		log.Fatalf("Unknown mode: %s. Choose from demo, backend, lb, client", *mode)
	}
}

// runBackendServer starts a standalone backend server.
func runBackendServer(id int, port string) {
	addr := ":" + port
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("Backend %d failed to listen on port %s: %v", id, port, err)
	}

	grpcServer := grpc.NewServer()
	invoicer.RegisterInvoicerServer(grpcServer, &BackendServer{id: id, port: port})

	log.Printf("[Backend %d] Server started on port %s", id, port)

	// Handle graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("[Backend %d] Serve error: %v", id, err)
		}
	}()

	<-stop
	log.Printf("[Backend %d] Shutting down gracefully...", id)
	grpcServer.GracefulStop()
	log.Printf("[Backend %d] Stopped.", id)
}

// runLoadBalancerServer starts the load balancer server.
func runLoadBalancerServer(port string, backendAddrs []string) {
	addr := ":" + port
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("Load balancer failed to listen on port %s: %v", port, err)
	}

	lb, err := NewRoundRobinBalancer(backendAddrs)
	if err != nil {
		log.Fatalf("Failed to initialize load balancer: %v", err)
	}

	grpcServer := grpc.NewServer()
	invoicer.RegisterInvoicerServer(grpcServer, lb)

	log.Printf("[LoadBalancer] Started on port %s, balancing across backends: %v", port, backendAddrs)

	// Handle graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("[LoadBalancer] Serve error: %v", err)
		}
	}()

	<-stop
	log.Printf("[LoadBalancer] Shutting down gracefully...")
	grpcServer.GracefulStop()
	log.Printf("[LoadBalancer] Stopped.")
}

// runClient runs a client that makes gRPC requests.
func runClient(address string) {
	conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[Client] Failed to dial Load Balancer at %s: %v", address, err)
	}
	defer conn.Close()

	client := invoicer.NewInvoicerClient(conn)

	// Perform 6 calls to show round-robin distribution over backends
	for i := 1; i <= 6; i++ {
		log.Printf("[Client] Sending Create request %d...", i)
		req := &invoicer.CreateRequest{
			Amount: &invoicer.Amount{
				Amount:   int64(i * 100),
				Currency: "USD",
			},
			From: fmt.Sprintf("Sender-%d", i),
			To:   fmt.Sprintf("Receiver-%d", i),
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := client.Create(ctx, req)
		cancel()

		if err != nil {
			log.Printf("[Client] Request %d failed: %v", i, err)
		} else {
			log.Printf("[Client] Request %d response: PDF=%q", i, string(resp.Pdf))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// runDemo automatically spins up 3 backend servers, 1 load balancer, and a client.
func runDemo() {
	log.Println("=== STARTING GRPC ROUND-ROBIN LOAD BALANCER DEMO ===")

	var wg sync.WaitGroup
	var backendAddrs []string
	var backendServers []*grpc.Server

	// 1. Start 3 backend servers on dynamically allocated ports
	for i := 1; i <= 3; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Fatalf("Failed to listen for backend %d: %v", i, err)
		}
		addr := lis.Addr().String()
		backendAddrs = append(backendAddrs, addr)

		server := grpc.NewServer()
		invoicer.RegisterInvoicerServer(server, &BackendServer{id: i, port: addr})
		backendServers = append(backendServers, server)

		log.Printf("[Demo] Starting Backend Server %d on %s", i, addr)
		wg.Add(1)
		go func(srv *grpc.Server, l net.Listener, id int) {
			defer wg.Done()
			if err := srv.Serve(l); err != nil && err != grpc.ErrServerStopped {
				log.Printf("[Demo] Backend %d serve error: %v", id, err)
			}
		}(server, lis, i)
	}

	// Wait slightly for backends to start up
	time.Sleep(200 * time.Millisecond)

	// 2. Start the Load Balancer on a dynamically allocated port
	lbLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("Failed to listen for load balancer: %v", err)
	}
	lbAddr := lbLis.Addr().String()

	lb, err := NewRoundRobinBalancer(backendAddrs)
	if err != nil {
		log.Fatalf("Failed to create load balancer: %v", err)
	}

	lbServer := grpc.NewServer()
	invoicer.RegisterInvoicerServer(lbServer, lb)

	log.Printf("[Demo] Starting Load Balancer Server on %s", lbAddr)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := lbServer.Serve(lbLis); err != nil && err != grpc.ErrServerStopped {
			log.Printf("[Demo] Load balancer serve error: %v", err)
		}
	}()

	// Wait slightly for load balancer to start up
	time.Sleep(200 * time.Millisecond)

	// 3. Run client to send requests
	log.Println("[Demo] Starting client requests...")
	runClient(lbAddr)

	// 4. Shutdown everything gracefully
	log.Println("[Demo] Stopping Load Balancer...")
	lbServer.GracefulStop()

	for i, srv := range backendServers {
		log.Printf("[Demo] Stopping Backend %d...", i+1)
		srv.GracefulStop()
	}

	wg.Wait()
	log.Println("=== DEMO FINISHED SUCCESSFULLY ===")
}
