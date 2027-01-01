package fancysauce

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestSharedTracing(t *testing.T) {
	host := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(host))
	defer tp.Shutdown(context.Background())
	c, err := Init(Config{APIKey: "fs_test_offline", Name: "app", Version: "3", TracerProvider: tp, Attribution: Attribution{"region": "east"}, Redact: func(value, key string) (string, error) { return "safe", nil }})
	if err != nil {
		t.Fatal(err)
	}
	other, err := Init(Config{APIKey: "fs_test_offline", TracerProvider: tp})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Shutdown(context.Background())
	other.post = func(context.Context, string, []byte, bool) error { t.Error("other client received a span"); return nil }
	var got []byte
	c.post = func(_ context.Context, path string, payload []byte, gzipBody bool) error {
		if !gzipBody || path != "/v1/traces" {
			t.Error("wrong export route")
		}
		r, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return err
		}
		defer r.Close()
		got, err = io.ReadAll(r)
		return err
	}
	ctx, parent := tp.Tracer("unrelated").Start(t.Context(), "unrelated-private-span")
	ctx = c.Attribute(ctx, Attribution{"member": "scope@example.org", "conversation": "thread-a"})
	_, span := c.Tracer().Start(ctx, "chat model", trace.WithAttributes(attribute.String("user.id", "explicit-user"), attribute.String("gen_ai.input.messages", "private-prompt")))
	span.End()
	parent.End()
	if err := c.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"explicit-user", "thread-a", "safe", "fancysauce.content.bytes", "service.version", "fancysauce.schema_version", SchemaVersion, "east", parent.SpanContext().SpanID().String(), span.SpanContext().TraceID().String()} {
		if !bytes.Contains(got, []byte(field)) {
			t.Errorf("missing %s", field)
		}
	}
	for _, field := range []string{"private-prompt", "scope@example.org", "unrelated-private-span", "fs_test_offline"} {
		if bytes.Contains(got, []byte(field)) {
			t.Errorf("leaked field %s", field)
		}
	}
	_, last := tp.Tracer("host").Start(ctx, "still-running")
	last.End()
	if len(host.Ended()) != 3 {
		t.Error("host pipeline was affected by shutdown")
	}
}

func TestRedactionAndByteLimit(t *testing.T) {
	const input = "gen_ai.input.messages"
	const output = "gen_ai.output.messages"
	const system = "gen_ai.system_instructions"
	c, err := Init(Config{APIKey: "fs_test_offline", Warn: func(string) {}, Redact: func(value, key string) (string, error) {
		switch key {
		case input:
			return strings.Repeat("a", maxContentBytes-1) + "€", nil
		case output:
			return value, errors.New("sensitive")
		default:
			panic("sensitive")
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Shutdown(t.Context())
	attrs := map[string]any{input: "raw", output: "raw", system: "raw"}
	c.sanitize(attrs)
	if !utf8.ValidString(attrs[input].(string)) || len(attrs[input].(string)) != maxContentBytes-1 || attrs["fancysauce.content.bytes"] != maxContentBytes-1 || attrs["fancysauce.content.truncated"] != true || len(attrs) != 3 {
		t.Fatal("content size or fail-closed redaction mismatch")
	}
}

func TestDeliverySizeSplitAndFailure(t *testing.T) {
	for _, status := range []int{413, 503} {
		c, err := Init(Config{APIKey: "fs_test_offline"})
		if err != nil {
			t.Fatal(err)
		}
		var sizes []int
		c.post = func(_ context.Context, _ string, b []byte, _ bool) error {
			r, err := gzip.NewReader(bytes.NewReader(b))
			if err != nil {
				return err
			}
			defer r.Close()
			var message struct {
				ResourceSpans []struct{ ScopeSpans []struct{ Spans []wireSpan } }
			}
			if err = json.NewDecoder(r).Decode(&message); err != nil {
				return err
			}
			n := len(message.ResourceSpans[0].ScopeSpans[0].Spans)
			sizes = append(sizes, n)
			if n > 1 {
				return &HTTPError{status}
			}
			return nil
		}
		for _, id := range []string{"a", "b", "c"} {
			if err := c.RecordBatchResult(t.Context(), BatchResult{Provider: "anthropic", Model: "model", BatchID: "batch", CustomID: id}); err != nil {
				t.Fatal(err)
			}
		}
		err = c.ForceFlush(t.Context())
		if status == http.StatusRequestEntityTooLarge {
			if err != nil || !reflect.DeepEqual(sizes, []int{3, 2, 1, 1, 1}) {
				t.Fatalf("split %v: %v", sizes, err)
			}
		} else if err == nil || c.Shutdown(t.Context()) == nil || len(sizes) != 1 {
			t.Fatal("unexpected retry or lost delivery error")
		}
		_ = c.Shutdown(t.Context())
	}
}

func TestFactoryLifetimes(t *testing.T) {
	c, err := Init(Config{APIKey: "fs_test_offline", Name: "app"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := c.Factory(Deployment{TenantID: "tenant", Host: "host", Namespace: "ns", InstallID: "install"})
	if err != nil {
		t.Fatal(err)
	}
	var scoped Job
	if err = f.Run("job", func(j Job) error { scoped = j; return nil }); err != nil {
		t.Fatal(err)
	}
	invoke := func(context.Context, []string) (Result, error) { t.Fatal("unexpected launch"); return Result{}, nil }
	if _, err := scoped.Claude(t.Context(), Step{Name: "build"}, invoke); err == nil {
		t.Error("expired handle")
	}
	independent := f.Job("job")
	if err = c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := independent.Codex(t.Context(), Step{Name: "review"}, invoke); err == nil {
		t.Error("shutdown ignored")
	}
	if err = f.Send(t.Context(), Batch{}); !errors.Is(err, errClosed) {
		t.Error("delivery after shutdown")
	}
}

func TestAITelemetry(t *testing.T) {
	for _, mode := range []ContentMode{ContentFull, ContentNone} {
		c, err := Init(Config{APIKey: "fs_test_offline", Content: mode})
		if err != nil {
			t.Fatal(err)
		}
		flags := c.AITelemetry()
		if !flags.IsEnabled || flags.Tracer != c.Tracer() || flags.RecordInputs != (mode == ContentFull) || flags.RecordOutputs != flags.RecordInputs {
			t.Fatal("incorrect content settings")
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if c.AITelemetry().IsEnabled {
			t.Error("telemetry enabled after shutdown")
		}
	}
}
