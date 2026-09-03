package dynamichttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"time"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/pkg/celenv"
	"github.com/baibeicha/weftloom/pkg/generator"
)

type ClientOptions struct {
	Headers         map[string]string
	InsecureSkipTLS bool
	ServerName      string
	Timeout         time.Duration
}

type Client struct {
	client  *http.Client
	target  string
	method  string
	path    string
	headers map[string]string
}

func NewClient(target string, routeInfo map[string]string, headers map[string]string, serverNames ...string) (*Client, error) {
	method := routeInfo["method"]
	path := routeInfo["path"]

	if method == "" || path == "" {
		return nil, errors.NewConfigError("invalid route info for HTTP client (missing method or path)", nil)
	}

	tlsConfig := &tls.Config{InsecureSkipVerify: true}
	if len(serverNames) > 0 && serverNames[0] != "" {
		tlsConfig.ServerName = serverNames[0]
	}

	tr := &http.Transport{
		MaxIdleConns:        2000,
		MaxIdleConnsPerHost: 2000,
		IdleConnTimeout:     60 * time.Second,
		TLSClientConfig:     tlsConfig,
		ForceAttemptHTTP2:   true,
	}

	return &Client{
		client:  &http.Client{Transport: tr, Timeout: 30 * time.Second},
		target:  target,
		method:  method,
		path:    path,
		headers: headers,
	}, nil
}

func (c *Client) Close() error {
	c.client.CloseIdleConnections()
	return nil
}

type PhaseTimings struct {
	DNSDone time.Duration
	TCPDone time.Duration
	TLSDone time.Duration
	TTFB    time.Duration
	Total   time.Duration
}

func (c *Client) BuildAndInvoke(ctx context.Context, schema *model.Schema) (time.Duration, error) {
	var bodyReader io.Reader

	if schema != nil {
		data := generator.Generate(schema, nil)
		b, err := json.Marshal(data)
		if err != nil {
			return 0, errors.NewGenError("failed to marshal HTTP request payload", err)
		}
		bodyReader = bytes.NewReader(b)
	}

	url := c.target + c.path
	req, err := http.NewRequestWithContext(ctx, c.method, url, bodyReader)
	if err != nil {
		return 0, errors.NewTransportError("failed to create HTTP request", err)
	}

	if bodyReader != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}

	start := time.Now()
	var ttfb time.Duration

	trace := &httptrace.ClientTrace{
		GotFirstResponseByte: func() {
			ttfb = time.Since(start)
		},
	}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))

	resp, err := c.client.Do(req)
	latency := time.Since(start)

	if err != nil {
		return latency, errors.NewTransportError("HTTP request failed", err)
	}

	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode >= 400 {
		return latency, fmt.Errorf("HTTP status %d (TTFB: %v)", resp.StatusCode, ttfb)
	}

	return latency, nil
}

func (c *Client) ExecuteScenarioStep(ctx context.Context, schema *model.Schema, templates map[string]string, state map[string]interface{}) (time.Duration, map[string]interface{}, error) {
	var bodyReader io.Reader
	var data map[string]interface{}

	if schema != nil {
		raw := generator.Generate(schema, nil)
		if m, ok := raw.(map[string]interface{}); ok {
			data = m
		} else {
			data = make(map[string]interface{})
		}

		if len(templates) > 0 {
			if err := celenv.DefaultEngine().ApplyTemplates(data, templates, state); err != nil {
				return 0, nil, err
			}
		}

		b, err := json.Marshal(data)
		if err != nil {
			return 0, nil, errors.NewGenError("failed to marshal HTTP request payload", err)
		}
		bodyReader = bytes.NewReader(b)
	}

	url := c.target + c.path
	req, err := http.NewRequestWithContext(ctx, c.method, url, bodyReader)
	if err != nil {
		return 0, nil, errors.NewTransportError("failed to create HTTP request", err)
	}

	if bodyReader != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}

	start := time.Now()
	resp, err := c.client.Do(req)
	latency := time.Since(start)

	if err != nil {
		return latency, nil, errors.NewTransportError("HTTP request failed", err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(resp.Body)

	var respMap map[string]interface{}
	if len(bodyBytes) > 0 {
		_ = json.Unmarshal(bodyBytes, &respMap)
	}

	if resp.StatusCode >= 400 {
		return latency, respMap, fmt.Errorf("HTTP status %d", resp.StatusCode)
	}

	return latency, respMap, nil
}
