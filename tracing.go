package fancysauce

import (
	"context"
	"crypto/rand"
	"errors"
	"runtime/debug"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	traceScope = "github.com/FancysauceAI/sauce-development-kit-go"
	batchScope = "@fancysauce/sdk/batch"
	chunkSize  = 64
)

var errClosed = errors.New("fancysauce: client is shut down")

func moduleVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, mod := range info.Deps {
			if mod.Path == traceScope && mod.Replace == nil && mod.Version != "" {
				return mod.Version
			}
		}
	}
	return "0.0.0"
}

func (c *Client) initTracing(cfg Config) {
	attrs := c.attribution(context.Background())
	attrs["fancysauce.schema_version"] = SchemaVersion
	attrs["fancysauce.sdk.version"] = moduleVersion()
	if cfg.Name != "" {
		attrs["service.name"] = cfg.Name
	}
	if cfg.Version != "" {
		attrs["service.version"] = cfg.Version
	}
	c.resource = wireAttributes(attrs)
	c.processor = &processor{client: c, owner: rand.Text()}
	c.provider = cfg.TracerProvider
	if c.provider == nil {
		c.provider = sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	}
	c.provider.RegisterSpanProcessor(c.processor)
	c.tracer = c.provider.Tracer(traceScope,
		trace.WithInstrumentationVersion(moduleVersion()),
		trace.WithInstrumentationAttributes(attribute.String("fancysauce.client", c.processor.owner)),
	)
}

// Tracer supplies a scoped OpenTelemetry tracer for custom GenAI integrations.
// Only spans from this client's tracer enter its exporter.
func (c *Client) Tracer() trace.Tracer { return c.tracer }

// AITelemetry adapts libraries that accept a tracer and explicit content flags.
type AITelemetry struct {
	Tracer                                 trace.Tracer
	IsEnabled, RecordInputs, RecordOutputs bool
}

func (c *Client) AITelemetry() AITelemetry {
	capture := c.captureContent()
	return AITelemetry{Tracer: c.tracer, IsEnabled: !c.closed.Load(), RecordInputs: capture, RecordOutputs: capture}
}

type processor struct {
	client  *Client
	owner   string
	mu      sync.Mutex
	inner   sdktrace.SpanProcessor
	stopped bool
}

func (p *processor) owns(s sdktrace.ReadOnlySpan) bool {
	scope := s.InstrumentationScope()
	if scope.Name != traceScope {
		return false
	}
	id, ok := scope.Attributes.Value("fancysauce.client")
	return ok && id.AsString() == p.owner
}

func (p *processor) OnStart(ctx context.Context, s sdktrace.ReadWriteSpan) {
	if p.client.closed.Load() || !p.owns(s) {
		return
	}
	attrs := p.client.attribution(ctx)
	for _, a := range s.Attributes() {
		switch a.Key {
		case "user.email", "user.id":
			delete(attrs, "user.email")
			delete(attrs, "user.id")
		case "session.id", "gen_ai.conversation.id":
			delete(attrs, "session.id")
			delete(attrs, "gen_ai.conversation.id")
		}
	}
	s.SetAttributes(spanAttributes(attrs)...)
}

func (p *processor) OnEnd(s sdktrace.ReadOnlySpan) {
	if !p.owns(s) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped || p.client.closed.Load() {
		return
	}
	// Factory-only applications never start an exporter goroutine.
	if p.inner == nil {
		p.inner = sdktrace.NewBatchSpanProcessor(spanExporter{p.client},
			sdktrace.WithMaxQueueSize(512),
			sdktrace.WithMaxExportBatchSize(chunkSize),
			sdktrace.WithBatchTimeout(2*time.Second),
		)
	}
	p.inner.OnEnd(s)
}

func (p *processor) ForceFlush(ctx context.Context) error {
	p.mu.Lock()
	inner := p.inner
	p.mu.Unlock()
	if inner == nil {
		return nil
	}
	return inner.ForceFlush(ctx)
}

func (p *processor) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return nil
	}
	p.stopped = true
	inner := p.inner
	p.mu.Unlock()
	if inner == nil {
		return nil
	}
	return inner.Shutdown(ctx)
}

func spanAttributes(attrs map[string]any) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(attrs))
	for k, v := range attrs {
		switch val := v.(type) {
		case string:
			out = append(out, attribute.String(k, val))
		case int:
			out = append(out, attribute.Int(k, val))
		case int64:
			out = append(out, attribute.Int64(k, val))
		case float64:
			out = append(out, attribute.Float64(k, val))
		case bool:
			out = append(out, attribute.Bool(k, val))
		case []string:
			out = append(out, attribute.StringSlice(k, val))
		}
	}
	return out
}

type callSpan struct{ span trace.Span }

func (c *Client) startSpan(ctx context.Context, name string, attrs map[string]any) callSpan {
	_, s := c.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(spanAttributes(attrs)...))
	return callSpan{s}
}

func (s callSpan) End(attrs map[string]any, err error) {
	s.span.SetAttributes(spanAttributes(attrs)...)
	if err != nil {
		s.span.SetStatus(codes.Error, "provider call failed")
	} else {
		s.span.SetStatus(codes.Ok, "")
	}
	s.span.End()
}

func (c *Client) captureContent() bool { return !c.closed.Load() && c.content == ContentFull }

func (c *Client) recordBatch(ctx context.Context, name string, attrs map[string]any, traceID [16]byte, spanID [8]byte, start, end time.Time) error {
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	if c.closed.Load() {
		return errClosed
	}
	if c.batchErr != nil {
		return c.batchErr
	}
	if len(c.pending) >= chunkSize {
		if err := c.flushBatch(ctx); err != nil {
			return err
		}
	}
	s := newWireSpan(trace.TraceID(traceID), trace.SpanID(spanID), name, start, end, attrs)
	s.Scope = batchScope
	s.Status.Code = 1
	c.pending = append(c.pending, s)
	return nil
}

func (c *Client) flushBatch(ctx context.Context) error {
	if len(c.pending) > 0 {
		c.batchErr = c.export(ctx, c.pending)
		c.pending = nil
	}
	return c.batchErr
}

// ForceFlush waits for queued factory runs, provider calls and batch results.
func (c *Client) ForceFlush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target := c.factory.boundary()
	err := c.processor.ForceFlush(ctx)
	c.batchMu.Lock()
	batchErr := c.flushBatch(ctx)
	c.batchMu.Unlock()
	return errors.Join(err, batchErr, c.factory.wait(ctx, target))
}

// Shutdown drains this client's queues and detaches it from the tracer provider.
func (c *Client) Shutdown(ctx context.Context) error {
	if c.closed.CompareAndSwap(false, true) {
		err := c.processor.Shutdown(ctx)
		c.provider.UnregisterSpanProcessor(c.processor)
		c.batchMu.Lock()
		batchErr := c.flushBatch(ctx)
		c.batchMu.Unlock()
		c.shutdownErr = errors.Join(err, batchErr, c.factory.stop(ctx))
		close(c.shutdown)
	} else {
		select {
		case <-c.shutdown:
			return c.finishShutdown(ctx)
		default:
		}
		select {
		case <-c.shutdown:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return c.finishShutdown(ctx)
}

func (c *Client) finishShutdown(ctx context.Context) error {
	if err := c.factory.finishReceipts(ctx); err != nil {
		return errors.Join(c.shutdownErr, err)
	}
	return c.shutdownErr
}
