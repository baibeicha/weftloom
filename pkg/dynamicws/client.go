package dynamicws

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/tidwall/gjson"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/ws"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

type Client struct {
	conn   *websocket.Conn
	config *ws.Config
}

func NewClient(cfg *ws.Config) (*Client, error) {
	headers := make(http.Header)
	for k, v := range cfg.WebSocket.Headers {
		headers.Add(k, v)
	}

	dialer := websocket.DefaultDialer
	dialer.HandshakeTimeout = 10 * time.Second
	dialer.EnableCompression = true

	conn, _, err := dialer.Dial(cfg.WebSocket.URL, headers)
	if err != nil {
		return nil, errors.NewTransportError(fmt.Sprintf("failed to dial websocket %s", cfg.WebSocket.URL), err)
	}

	// Setup ping/pong handler
	conn.SetPingHandler(func(appData string) error {
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
	})

	return &Client{
		conn:   conn,
		config: cfg,
	}, nil
}

func (c *Client) Close() error {
	_ = c.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	return c.conn.Close()
}

func applyTemplate(template string) string {
	res := template
	if strings.Contains(res, "{{uuid}}") {
		res = strings.ReplaceAll(res, "{{uuid}}", uuid.NewString())
	}
	if strings.Contains(res, "{{now_unix_nano}}") {
		res = strings.ReplaceAll(res, "{{now_unix_nano}}", fmt.Sprintf("%d", time.Now().UnixNano()))
	}
	if strings.Contains(res, "{{now_rfc3339}}") {
		res = strings.ReplaceAll(res, "{{now_rfc3339}}", time.Now().UTC().Format(time.RFC3339))
	}
	return res
}

func (c *Client) getMessagePayload() (int, []byte) {
	msgConfig := c.config.WebSocket.Messages[0]
	payload := applyTemplate(msgConfig.Template)

	msgType := websocket.TextMessage
	if strings.EqualFold(c.config.WebSocket.Mode, "binary") {
		msgType = websocket.BinaryMessage
	}
	return msgType, []byte(payload)
}

func (c *Client) StreamPingPong(ctx context.Context, sink metrics.EventSink, count int, limiter *rate.Limiter) error {
	start := time.Now()
	sink.RecordStreamOpened(time.Since(start))
	defer func() {
		sink.RecordStreamClosed(time.Since(start))
	}()

	msgConfig := c.config.WebSocket.Messages[0]
	requiresCorrelation := msgConfig.Match.ResponseField != "" && msgConfig.Match.RequestField != ""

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

		msgType, payloadBytes := c.getMessagePayload()
		payloadStr := string(payloadBytes)

		var reqID string
		if requiresCorrelation {
			reqID = gjson.Get(payloadStr, msgConfig.Match.RequestField).String()
		}

		actualSendStart := time.Now()
		sink.RecordMessageSent()

		if err := c.conn.WriteMessage(msgType, payloadBytes); err != nil {
			sink.RecordError(err)
			return err
		}

		_, respBytes, err := c.conn.ReadMessage()
		if err != nil {
			sink.RecordError(err)
			return err
		}

		actualEnd := time.Now()
		rawLatency := actualEnd.Sub(actualSendStart)
		correctedLatency := actualEnd.Sub(scheduledAt)

		sink.RecordMessageReceived()
		sink.RecordRawLatency(rawLatency)

		if requiresCorrelation {
			respID := gjson.Get(string(respBytes), msgConfig.Match.ResponseField).String()
			if respID == reqID {
				sink.RecordMessageLatency(correctedLatency)
			} else {
				sink.RecordError(fmt.Errorf("correlation ID mismatch: expected %s, got %s", reqID, respID))
			}
		} else {
			sink.RecordMessageLatency(correctedLatency)
		}
	}

	return nil
}

func (c *Client) StreamFireAndForget(ctx context.Context, sink metrics.EventSink, count int, limiter *rate.Limiter) error {
	start := time.Now()
	sink.RecordStreamOpened(time.Since(start))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_, _, err := c.conn.ReadMessage()
			if err != nil {
				return
			}
			sink.RecordMessageReceived()
		}
	}()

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

		msgType, payloadBytes := c.getMessagePayload()
		sink.RecordMessageSent()
		if err := c.conn.WriteMessage(msgType, payloadBytes); err != nil {
			sink.RecordError(err)
			return err
		}
	}

	sink.RecordStreamClosed(time.Since(start))
	return nil
}

func (c *Client) StreamAsyncDuplex(ctx context.Context, sink metrics.EventSink, count int, limiter *rate.Limiter) error {
	start := time.Now()
	sink.RecordStreamOpened(time.Since(start))

	msgConfig := c.config.WebSocket.Messages[0]
	requiresCorrelation := msgConfig.Match.ResponseField != "" && msgConfig.Match.RequestField != ""

	var inflight sync.Map
	var timeQueue chan time.Time
	if !requiresCorrelation {
		qSize := count
		if qSize <= 0 {
			qSize = 100000
		}
		timeQueue = make(chan time.Time, qSize)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_, respBytes, err := c.conn.ReadMessage()
			if err != nil {
				return
			}
			actualEnd := time.Now()
			sink.RecordMessageReceived()

			if requiresCorrelation {
				respID := gjson.Get(string(respBytes), msgConfig.Match.ResponseField).String()
				if val, loaded := inflight.LoadAndDelete(respID); loaded {
					scheduledAt := val.(time.Time)
					sink.RecordMessageLatency(actualEnd.Sub(scheduledAt))
				} else {
					sink.RecordError(fmt.Errorf("correlation ID not found in inflight map: %s", respID))
				}
			} else {
				select {
				case scheduledAt := <-timeQueue:
					sink.RecordMessageLatency(actualEnd.Sub(scheduledAt))
				default:
				}
			}
		}
	}()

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

		msgType, payloadBytes := c.getMessagePayload()
		payloadStr := string(payloadBytes)

		if requiresCorrelation {
			reqID := gjson.Get(payloadStr, msgConfig.Match.RequestField).String()
			inflight.Store(reqID, scheduledAt)
		} else {
			select {
			case timeQueue <- scheduledAt:
			default:
				sink.RecordError(errors.NewExecutionError("in-flight request queue full", nil))
				return fmt.Errorf("in-flight request queue full")
			}
		}

		sink.RecordMessageSent()
		if err := c.conn.WriteMessage(msgType, payloadBytes); err != nil {
			sink.RecordError(err)
			return err
		}
	}

	sink.RecordStreamClosed(time.Since(start))
	return nil
}
