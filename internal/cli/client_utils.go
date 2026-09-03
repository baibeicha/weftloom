package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/protocol"
)

// dialController establishes a gRPC connection to the cluster controller.
func dialController(addr, token, tokenFile, caFile, certFile, keyFile string) (*grpc.ClientConn, error) {
	if token == "" && tokenFile != "" {
		data, err := os.ReadFile(tokenFile)
		if err != nil {
			return nil, errors.NewConfigError("failed to read auth token file", err)
		}
		token = strings.TrimSpace(string(data))
	}

	var opts []grpc.DialOption

	// Transport security
	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, errors.NewTransportError("failed to load TLS client certificates", err)
		}
		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		}
		if caFile != "" {
			caCert, err := os.ReadFile(caFile)
			if err != nil {
				return nil, errors.NewTransportError("failed to read TLS CA certificate", err)
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(caCert)
			tlsConfig.RootCAs = pool
		}
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	} else if caFile != "" {
		caCert, err := os.ReadFile(caFile)
		if err != nil {
			return nil, errors.NewTransportError("failed to read TLS CA certificate", err)
		}
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(caCert)
		tlsConfig := &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		}
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	// Auth interceptors
	if token != "" {
		authUnary := func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
			md := metadata.Pairs(protocol.AuthHeader, protocol.AuthBearer+token)
			ctx = metadata.NewOutgoingContext(ctx, md)
			return invoker(ctx, method, req, reply, cc, callOpts...)
		}
		authStream := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, callOpts ...grpc.CallOption) (grpc.ClientStream, error) {
			md := metadata.Pairs(protocol.AuthHeader, protocol.AuthBearer+token)
			ctx = metadata.NewOutgoingContext(ctx, md)
			return streamer(ctx, desc, cc, method, callOpts...)
		}
		opts = append(opts, grpc.WithUnaryInterceptor(authUnary), grpc.WithStreamInterceptor(authStream))
	}

	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, errors.NewTransportError("failed to connect to controller", err)
	}

	return conn, nil
}

func parseLabels(raw []string) map[string]string {
	labels := make(map[string]string)
	for _, entry := range raw {
		parts := strings.Split(entry, ",")
		for _, p := range parts {
			kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
			if len(kv) == 2 {
				labels[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
			}
		}
	}
	return labels
}
