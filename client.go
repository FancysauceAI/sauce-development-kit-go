// Package fancysauce attributes AI calls and agent executions to their callers.
package fancysauce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type ContentMode string

const (
	ContentFull   ContentMode = "full"
	ContentNone   ContentMode = "none"
	SchemaVersion             = "1.0.1"
)

// Config holds the application's ingest credential, never a provider key.
type Config struct {
	APIKey                  string `json:"-"`
	Name, Version, Endpoint string
	Attribution             Attribution
	// DisableFactoryAttribution skips SDK collector setup, factory evidence and delivery.
	// Provider tracing and batch result recording are independent.
	DisableFactoryAttribution bool
	// Content defaults to ContentFull. ContentNone disables prompt and response capture.
	Content ContentMode
	// Redact receives serialized content and its attribute name. Errors drop the value.
	Redact func(value, key string) (string, error)
	// Warn receives deduplicated diagnostics. The default writes to the standard logger.
	Warn func(string)
	// Debug logs normalized attribution and metadata key names, never their values.
	Debug bool
	// TracerProvider optionally shares the host's tracing pipeline. The host retains ownership.
	TracerProvider *sdktrace.TracerProvider
}

type Client struct {
	disableFactoryAttribution bool

	name        string
	defaults    Attribution
	content     ContentMode
	redact      func(string, string) (string, error)
	diagnostic  func(string)
	debug       bool
	warnMu      sync.Mutex
	warnings    map[string]bool
	post        func(context.Context, string, []byte, bool) error
	tracer      trace.Tracer
	provider    *sdktrace.TracerProvider
	processor   *processor
	resource    []keyValue
	batchMu     sync.Mutex
	pending     []wireSpan
	batchErr    error
	closed      atomic.Bool
	shutdown    sync.Once
	shutdownErr error
}

// Init creates an independent client without changing global OpenTelemetry state.
func Init(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.APIKey) == "" || strings.ContainsAny(cfg.APIKey, "\r\n") {
		return nil, errors.New("fancysauce: API key is required")
	}
	base := strings.TrimRight(cfg.Endpoint, "/")
	if cfg.Endpoint == "" {
		base = "https://ingest.fancysauce.ai"
	}
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(base, "?#") {
		return nil, errors.New("fancysauce: invalid ingest endpoint")
	}
	local := u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"
	if u.Scheme != "https" && !(u.Scheme == "http" && local) {
		return nil, errors.New("fancysauce: HTTPS required outside loopback")
	}
	if cfg.Content == "" {
		cfg.Content = ContentFull
	}
	if cfg.Content != ContentFull && cfg.Content != ContentNone {
		return nil, errors.New("fancysauce: invalid content mode")
	}
	c := &Client{
		disableFactoryAttribution: cfg.DisableFactoryAttribution,
		name:                      cfg.Name, content: cfg.Content, redact: cfg.Redact,
		debug: cfg.Debug, diagnostic: cfg.Warn, warnings: make(map[string]bool),
	}
	if !strings.HasPrefix(cfg.APIKey, "fs_") {
		c.warn("expected a FancySauce key beginning with fs_")
	}
	c.defaults = c.normalizeAttribution(cfg.Attribution)
	c.post = sender(base, cfg.APIKey)
	c.initTracing(cfg)
	return c, nil
}

func (c *Client) warn(msg string) {
	c.warnMu.Lock()
	if c.warnings[msg] || len(c.warnings) >= 64 {
		c.warnMu.Unlock()
		return
	}
	c.warnings[msg] = true
	c.warnMu.Unlock()
	if c.diagnostic != nil {
		c.diagnostic(msg)
	} else {
		log.Print("fancysauce: ", msg)
	}
}

type HTTPError struct{ StatusCode int }

func (e *HTTPError) Error() string {
	return fmt.Sprintf("fancysauce: delivery failed (HTTP %d)", e.StatusCode)
}

func sender(base, key string) func(context.Context, string, []byte, bool) error {
	transport := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return func(ctx context.Context, path string, payload []byte, compressed bool) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		if compressed {
			req.Header.Set("Content-Encoding", "gzip")
		}
		res, err := transport.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
		if res.StatusCode != http.StatusNoContent && !(compressed && res.StatusCode >= 200 && res.StatusCode < 300) {
			return &HTTPError{res.StatusCode}
		}
		return nil
	}
}

// Send posts one factory batch. It is a no-op when factory attribution is disabled.
// The application owns any retry policy.
func (f *Factory) Send(ctx context.Context, batch Batch) error {
	if f == nil || f.client == nil || f.client.closed.Load() {
		return errClosed
	}
	if f.client.disableFactoryAttribution {
		return nil
	}
	payload, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	return f.client.post(ctx, "/v1/factory-runs", payload, false)
}
