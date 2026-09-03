package dynamicgrpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/pkg/celenv"
	"github.com/baibeicha/weftloom/pkg/generator"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

type ClientOptions struct {
	Insecure   bool
	CAFile     string
	CertFile   string
	KeyFile    string
	ServerName string
	Metadata   map[string]string
	PoolSize   int
	Keepalive  time.Duration
	Timeout    time.Duration
}

type ClientOption func(*ClientOptions)

func WithInsecure() ClientOption {
	return func(o *ClientOptions) {
		o.Insecure = true
	}
}

func WithTLS(caFile, certFile, keyFile string) ClientOption {
	return func(o *ClientOptions) {
		o.Insecure = false
		o.CAFile = caFile
		o.CertFile = certFile
		o.KeyFile = keyFile
	}
}

func WithTLSServerName(serverName string) ClientOption {
	return func(o *ClientOptions) {
		o.ServerName = serverName
	}
}

func WithMetadata(md map[string]string) ClientOption {
	return func(o *ClientOptions) {
		o.Metadata = md
	}
}

func WithPoolSize(size int) ClientOption {
	return func(o *ClientOptions) {
		if size > 0 {
			o.PoolSize = size
		}
	}
}

type Client struct {
	conns      []*grpc.ClientConn
	connIdx    uint64
	methodDesc protoreflect.MethodDescriptor
	fullMethod string
	md         metadata.MD
	opts       ClientOptions
	reqPool    sync.Pool
	respPool   sync.Pool
}

func NewClient(target string, methodDesc protoreflect.MethodDescriptor, opts ...ClientOption) (*Client, error) {
	cfg := ClientOptions{
		Insecure: true,
		PoolSize: 1,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	var dialOpts []grpc.DialOption
	if cfg.Insecure {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		tlsConfig := &tls.Config{}
		if cfg.ServerName != "" {
			tlsConfig.ServerName = cfg.ServerName
		}
		if cfg.CAFile != "" {
			caPem, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, errors.NewTransportError(fmt.Sprintf("failed to read CA file: %s", cfg.CAFile), err)
			}
			certPool := x509.NewCertPool()
			if !certPool.AppendCertsFromPEM(caPem) {
				return nil, errors.NewTransportError("failed to append CA certificates", nil)
			}
			tlsConfig.RootCAs = certPool
		}
		if cfg.CertFile != "" && cfg.KeyFile != "" {
			cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
			if err != nil {
				return nil, errors.NewTransportError("failed to load client keypair", err)
			}
			tlsConfig.Certificates = []tls.Certificate{cert}
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	}

	if cfg.Keepalive > 0 {
		dialOpts = append(dialOpts, grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                cfg.Keepalive,
			Timeout:             5 * time.Second,
			PermitWithoutStream: true,
		}))
	}

	conns := make([]*grpc.ClientConn, cfg.PoolSize)
	for i := 0; i < cfg.PoolSize; i++ {
		conn, err := grpc.NewClient(target, dialOpts...)
		if err != nil {
			return nil, errors.NewTransportError(fmt.Sprintf("failed to dial target %s", target), err)
		}
		conns[i] = conn
	}

	serviceName := string(methodDesc.Parent().(protoreflect.ServiceDescriptor).FullName())
	methodName := string(methodDesc.Name())

	var md metadata.MD
	if len(cfg.Metadata) > 0 {
		md = metadata.New(cfg.Metadata)
	}

	inputDesc := methodDesc.Input()
	outputDesc := methodDesc.Output()

	return &Client{
		conns:      conns,
		methodDesc: methodDesc,
		fullMethod: fmt.Sprintf("/%s/%s", serviceName, methodName),
		md:         md,
		opts:       cfg,
		reqPool: sync.Pool{
			New: func() interface{} {
				return dynamicpb.NewMessage(inputDesc)
			},
		},
		respPool: sync.Pool{
			New: func() interface{} {
				return dynamicpb.NewMessage(outputDesc)
			},
		},
	}, nil
}

func (c *Client) getConn() *grpc.ClientConn {
	if len(c.conns) == 1 {
		return c.conns[0]
	}
	idx := atomic.AddUint64(&c.connIdx, 1) % uint64(len(c.conns))
	return c.conns[idx]
}

func (c *Client) Close() error {
	var firstErr error
	for _, conn := range c.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *Client) withMD(ctx context.Context) context.Context {
	if len(c.md) > 0 {
		return metadata.NewOutgoingContext(ctx, c.md)
	}
	return ctx
}

func (c *Client) GetRequestMessage() *dynamicpb.Message {
	msg := c.reqPool.Get().(*dynamicpb.Message)
	msg.Reset()
	return msg
}

func (c *Client) PutRequestMessage(msg *dynamicpb.Message) {
	if msg != nil {
		msg.Reset()
		c.reqPool.Put(msg)
	}
}

func (c *Client) GetResponseMessage() *dynamicpb.Message {
	msg := c.respPool.Get().(*dynamicpb.Message)
	msg.Reset()
	return msg
}

func (c *Client) PutResponseMessage(msg *dynamicpb.Message) {
	if msg != nil {
		msg.Reset()
		c.respPool.Put(msg)
	}
}

func (c *Client) PopulateRequest(schema *model.Schema, reqMsg *dynamicpb.Message) error {
	reqMsg.Reset()
	data := generator.Generate(schema, nil)
	if err := generator.MapToDynamicPB(data, reqMsg); err != nil {
		// Fallback to JSON roundtrip if direct map encounters an unhandled edge case
		b, jsonErr := json.Marshal(data)
		if jsonErr != nil {
			return errors.NewGenError("failed to marshal generated data to JSON", jsonErr)
		}
		if unmarshalErr := protojson.Unmarshal(b, reqMsg); unmarshalErr != nil {
			return errors.NewGenError("failed to unmarshal JSON to dynamicpb", unmarshalErr)
		}
	}
	return nil
}

func (c *Client) BuildRequest(schema *model.Schema) (*dynamicpb.Message, error) {
	reqMsg := c.GetRequestMessage()
	if err := c.PopulateRequest(schema, reqMsg); err != nil {
		c.PutRequestMessage(reqMsg)
		return nil, err
	}
	return reqMsg, nil
}

func (c *Client) NewResponseMessage() *dynamicpb.Message {
	return dynamicpb.NewMessage(c.methodDesc.Output())
}

func (c *Client) BuildAndInvoke(ctx context.Context, schema *model.Schema, respMsg interface{}) (time.Duration, error) {
	reqMsg := c.GetRequestMessage()
	defer c.PutRequestMessage(reqMsg)

	if err := c.PopulateRequest(schema, reqMsg); err != nil {
		return 0, err
	}
	return c.InvokeWithPrebuilt(ctx, reqMsg, respMsg)
}

func (c *Client) InvokeWithPrebuilt(ctx context.Context, reqMsg interface{}, respMsg interface{}) (time.Duration, error) {
	ctx = c.withMD(ctx)
	conn := c.getConn()

	start := time.Now()
	err := conn.Invoke(ctx, c.fullMethod, reqMsg, respMsg)
	latency := time.Since(start)

	if err != nil {
		return latency, err
	}

	return latency, nil
}

// ExecuteScenarioStep executes a step within a scenario applying CEL templates and extracting responses.
func (c *Client) ExecuteScenarioStep(ctx context.Context, schema *model.Schema, templates map[string]string, state map[string]interface{}) (time.Duration, map[string]interface{}, error) {
	reqMsg := c.GetRequestMessage()
	defer c.PutRequestMessage(reqMsg)

	respMsg := c.GetResponseMessage()
	defer c.PutResponseMessage(respMsg)

	// 1. Generate base data
	data := generator.Generate(schema, nil)
	m, ok := data.(map[string]interface{})
	if !ok {
		m = make(map[string]interface{})
	}

	// 2. Apply CEL templates
	if len(templates) > 0 {
		if err := celenv.DefaultEngine().ApplyTemplates(m, templates, state); err != nil {
			return 0, nil, err
		}
	}

	// 3. Populate dynamicpb message
	if err := generator.MapToDynamicPB(m, reqMsg); err != nil {
		b, jsonErr := json.Marshal(m)
		if jsonErr != nil {
			return 0, nil, errors.NewGenError("failed to marshal generated data to JSON", jsonErr)
		}
		if unmarshalErr := protojson.Unmarshal(b, reqMsg); unmarshalErr != nil {
			return 0, nil, errors.NewGenError("failed to unmarshal JSON to dynamicpb", unmarshalErr)
		}
	}

	// 4. Invoke
	latency, err := c.InvokeWithPrebuilt(ctx, reqMsg, respMsg)
	if err != nil {
		return latency, nil, err
	}

	// 5. Convert response to map
	respMap := generator.DynamicPBToMap(respMsg)
	return latency, respMap, nil
}

// StreamPingPong establishes a stream and executes a ping-pong pattern.
func (c *Client) StreamPingPong(ctx context.Context, schema *model.Schema, sink metrics.EventSink, count int, limiter *rate.Limiter) error {
	ctx = c.withMD(ctx)
	conn := c.getConn()

	streamDesc := &grpc.StreamDesc{
		StreamName:    string(c.methodDesc.Name()),
		ServerStreams: c.methodDesc.IsStreamingServer(),
		ClientStreams: c.methodDesc.IsStreamingClient(),
	}

	start := time.Now()
	stream, err := conn.NewStream(ctx, streamDesc, c.fullMethod)
	if err != nil {
		sink.RecordError(err)
		return err
	}
	sink.RecordStreamOpened(time.Since(start))
	defer func() {
		sink.RecordStreamClosed(time.Since(start))
	}()

	reqMsg := c.GetRequestMessage()
	defer c.PutRequestMessage(reqMsg)

	respMsg := c.GetResponseMessage()
	defer c.PutResponseMessage(respMsg)

	for i := 0; count == 0 || i < count; i++ {
		if ctx.Err() != nil {
			break
		}

		now := time.Now()
		scheduledAt := now
		if limiter != nil {
			res := limiter.Reserve()
			if !res.OK() {
				break
			}
			delay := res.DelayFrom(now)
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					res.Cancel()
					return ctx.Err()
				}
			}
			scheduledAt = now.Add(delay)
		}

		if err := c.PopulateRequest(schema, reqMsg); err != nil {
			sink.RecordError(err)
			return err
		}

		sink.RecordMessageSent()

		if err := stream.SendMsg(reqMsg); err != nil {
			sink.RecordError(err)
			return err
		}

		if err := stream.RecvMsg(respMsg); err != nil {
			sink.RecordError(err)
			return err
		}

		actualEnd := time.Now()
		sink.RecordMessageReceived()
		sink.RecordMessageLatency(actualEnd.Sub(scheduledAt))

		respMsg.Reset()
	}

	return stream.CloseSend()
}

// StreamFireAndForget sends messages as fast as possible without waiting for responses.
func (c *Client) StreamFireAndForget(ctx context.Context, schema *model.Schema, sink metrics.EventSink, count int, limiter *rate.Limiter) error {
	ctx = c.withMD(ctx)
	conn := c.getConn()

	streamDesc := &grpc.StreamDesc{
		StreamName:    string(c.methodDesc.Name()),
		ServerStreams: c.methodDesc.IsStreamingServer(),
		ClientStreams: c.methodDesc.IsStreamingClient(),
	}

	start := time.Now()
	stream, err := conn.NewStream(ctx, streamDesc, c.fullMethod)
	if err != nil {
		sink.RecordError(err)
		return err
	}
	sink.RecordStreamOpened(time.Since(start))

	done := make(chan struct{})
	go func() {
		defer close(done)
		respMsg := c.GetResponseMessage()
		defer c.PutResponseMessage(respMsg)
		for {
			if err := stream.RecvMsg(respMsg); err != nil {
				return
			}
			sink.RecordMessageReceived()
			respMsg.Reset()
		}
	}()

	reqMsg := c.GetRequestMessage()
	defer c.PutRequestMessage(reqMsg)

	for i := 0; count == 0 || i < count; i++ {
		if ctx.Err() != nil {
			break
		}

		if limiter != nil {
			res := limiter.Reserve()
			if !res.OK() {
				break
			}
			delay := res.DelayFrom(time.Now())
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					res.Cancel()
					return ctx.Err()
				}
			}
		}

		if err := c.PopulateRequest(schema, reqMsg); err != nil {
			sink.RecordError(err)
			return err
		}

		sink.RecordMessageSent()

		if err := stream.SendMsg(reqMsg); err != nil {
			sink.RecordError(err)
			return err
		}
	}

	err = stream.CloseSend()
	<-done
	sink.RecordStreamClosed(time.Since(start))
	return err
}

// StreamAsyncDuplex sends and receives asynchronously using a FIFO queue to track latency.
func (c *Client) StreamAsyncDuplex(ctx context.Context, schema *model.Schema, sink metrics.EventSink, count int, limiter *rate.Limiter) error {
	ctx = c.withMD(ctx)
	conn := c.getConn()

	streamDesc := &grpc.StreamDesc{
		StreamName:    string(c.methodDesc.Name()),
		ServerStreams: c.methodDesc.IsStreamingServer(),
		ClientStreams: c.methodDesc.IsStreamingClient(),
	}

	start := time.Now()
	stream, err := conn.NewStream(ctx, streamDesc, c.fullMethod)
	if err != nil {
		sink.RecordError(err)
		return err
	}
	sink.RecordStreamOpened(time.Since(start))

	qSize := count
	if qSize <= 0 {
		qSize = 100000
	}
	timeQueue := make(chan time.Time, qSize)

	done := make(chan struct{})
	go func() {
		defer close(done)
		respMsg := c.GetResponseMessage()
		defer c.PutResponseMessage(respMsg)
		for {
			if err := stream.RecvMsg(respMsg); err != nil {
				return
			}
			actualEnd := time.Now()

			select {
			case scheduledAt := <-timeQueue:
				sink.RecordMessageReceived()
				sink.RecordMessageLatency(actualEnd.Sub(scheduledAt))
			default:
				sink.RecordMessageReceived()
			}
			respMsg.Reset()
		}
	}()

	reqMsg := c.GetRequestMessage()
	defer c.PutRequestMessage(reqMsg)

	for i := 0; count == 0 || i < count; i++ {
		if ctx.Err() != nil {
			break
		}

		now := time.Now()
		scheduledAt := now
		if limiter != nil {
			res := limiter.Reserve()
			if !res.OK() {
				break
			}
			delay := res.DelayFrom(now)
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					res.Cancel()
					return ctx.Err()
				}
			}
			scheduledAt = now.Add(delay)
		}

		if err := c.PopulateRequest(schema, reqMsg); err != nil {
			sink.RecordError(err)
			return err
		}

		select {
		case timeQueue <- scheduledAt:
		default:
			sink.RecordError(errors.NewExecutionError(fmt.Sprintf("in-flight request queue full (capacity %d)", qSize), nil))
			return fmt.Errorf("in-flight request queue full")
		}

		sink.RecordMessageSent()

		if err := stream.SendMsg(reqMsg); err != nil {
			sink.RecordError(err)
			return err
		}
	}

	err = stream.CloseSend()
	<-done
	sink.RecordStreamClosed(time.Since(start))
	return err
}
