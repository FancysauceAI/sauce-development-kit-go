package fancysauce

import (
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBatchIdentity(t *testing.T) {
	r := BatchResult{Provider: "anthropic", BatchID: "batch-1", CustomID: "request-1"}
	trace, span := r.ids()
	if hex.EncodeToString(trace[:]) != "da83c1d01dca8957ba6982836e1dc8c7" || hex.EncodeToString(span[:]) != "c278dcd39b647a05" {
		t.Fatalf("batch IDs differ from the TypeScript SDK: %x %x", trace, span)
	}
	r.CustomID = "request-2"
	if next, id := r.ids(); next != trace || id == span {
		t.Fatal("wrong grouping across requests")
	}
	r.Provider = "openai"
	if next, _ := r.ids(); next == trace {
		t.Fatal("providers shared a trace")
	}
}

func TestInvalidBatchResult(t *testing.T) {
	negative := int64(-1)
	c := new(Client)
	for field, mutate := range map[string]func(*BatchResult){
		"provider":                       func(r *BatchResult) { r.Provider = "" },
		"model":                          func(r *BatchResult) { r.Model = " " },
		"batchId":                        func(r *BatchResult) { r.BatchID = "\n" },
		"customId":                       func(r *BatchResult) { r.CustomID = "" },
		"usage.inputTokens":              func(r *BatchResult) { r.Usage.InputTokens = -1 },
		"usage.outputTokens":             func(r *BatchResult) { r.Usage.OutputTokens = -1 },
		"usage.cacheReadInputTokens":     func(r *BatchResult) { r.Usage.CacheReadInputTokens = &negative },
		"usage.cacheCreationInputTokens": func(r *BatchResult) { r.Usage.CacheCreationInputTokens = &negative },
	} {
		r := BatchResult{Provider: "anthropic", BatchID: "batch-1", CustomID: "request-1", Model: "test"}
		mutate(&r)
		if err := c.RecordBatchResult(t.Context(), r); err == nil || !strings.Contains(err.Error(), field) {
			t.Fatalf("invalid %s: %v", field, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.RecordBatchResult(ctx, BatchResult{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestBatchDelivery(t *testing.T) {
	type value struct {
		StringValue, IntValue string
		ArrayValue            struct {
			Values []struct{ StringValue string }
		}
	}
	type span struct {
		TraceID, SpanID, ParentSpanID, Name, StartTimeUnixNano, EndTimeUnixNano string
		Kind                                                                    int
		Status                                                                  struct{ Code int }
		Attributes                                                              []struct {
			Key   string
			Value value
		}
	}
	var mu sync.Mutex
	var received []span
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" || r.Header.Get("Authorization") != "Bearer fs_test_local" || r.Header.Get("Content-Encoding") != "gzip" {
			t.Error("unexpected batch transport")
		}
		z, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		defer z.Close()
		var payload struct {
			ResourceSpans []struct{ ScopeSpans []struct{ Spans []span } }
		}
		if err := json.NewDecoder(z).Decode(&payload); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, rs := range payload.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				received = append(received, ss.Spans...)
			}
		}
		w.WriteHeader(200)
	}))
	defer server.Close()
	c, err := Init(Config{APIKey: "fs_test_local", Endpoint: server.URL, Attribution: Attribution{"region": "test", "member": "user-id"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	ctx := c.Attribute(t.Context(), Attribution{"product": "ambient", "project": "example"})
	end := time.Unix(1791160800, 0)
	read, write := int64(0), int64(30)
	r := BatchResult{
		Provider: "anthropic", BatchID: "batch-1", CustomID: "request-1", Model: "test-model",
		Usage:      BatchResultUsage{InputTokens: 12000, OutputTokens: 1500, CacheReadInputTokens: &read, CacheCreationInputTokens: &write},
		ResponseID: "msg_1", FinishReason: "end_turn", StartTime: end.Add(-time.Hour), EndTime: end,
		Attribution: Attribution{"product": "specific", "member": "Test@Example.com"}, Metadata: Attribution{"variant": "A"},
	}
	if err := c.RecordBatchResult(ctx, r); err != nil {
		t.Fatal(err)
	}
	r.CustomID = "request-2"
	r.Usage = BatchResultUsage{}
	r.StartTime = end.Add(time.Minute)
	r.Attribution = nil
	if err := c.RecordBatchResult(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := c.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("got %d batch spans", len(received))
	}
	one, two := received[0], received[1]
	if one.TraceID != "da83c1d01dca8957ba6982836e1dc8c7" || one.SpanID != "c278dcd39b647a05" || one.ParentSpanID != "" ||
		one.Kind != 3 || one.Status.Code != 1 || one.Name != "chat test-model" {
		t.Fatalf("unexpected span %+v", one)
	}
	if one.StartTimeUnixNano != strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10) ||
		one.EndTimeUnixNano != strconv.FormatInt(end.UnixNano(), 10) || two.StartTimeUnixNano != two.EndTimeUnixNano {
		t.Fatal("unexpected batch timestamps")
	}
	values := func(s span) map[string]value {
		out := make(map[string]value)
		for _, kv := range s.Attributes {
			if kv.Key == "gen_ai.input.messages" || kv.Key == "gen_ai.output.messages" || kv.Key == "gen_ai.system_instructions" {
				t.Errorf("content attribute %s on batch", kv.Key)
			}
			out[kv.Key] = kv.Value
		}
		return out
	}
	a, b := values(one), values(two)
	for k, want := range map[string]string{
		"gen_ai.provider.name": "anthropic", "gen_ai.operation.name": "chat", "gen_ai.response.model": "test-model", "gen_ai.request.model": "test-model",
		"gen_ai.response.id": "msg_1", "fancysauce.batch.id": "batch-1", "fancysauce.batch.custom_id": "request-1", "fancysauce.service_tier": "batch",
		"fancysauce.attribution.region": "test", "fancysauce.attribution.project": "example", "fancysauce.attribution.product": "specific",
		"fancysauce.metadata.variant": "A", "user.email": "test@example.com",
	} {
		if got := a[k].StringValue; got != want {
			t.Errorf("%s=%q, want %q", k, got, want)
		}
	}
	if a["user.id"].StringValue != "" || b["user.id"].StringValue != "user-id" || b["fancysauce.attribution.product"].StringValue != "ambient" {
		t.Error("batch attribution escaped scope")
	}
	if reasons := a["gen_ai.response.finish_reasons"].ArrayValue.Values; len(reasons) != 1 || reasons[0].StringValue != "end_turn" {
		t.Error("missing finish reason")
	}
	for k, want := range map[string]string{"input_tokens": "12000", "output_tokens": "1500", "cache_read.input_tokens": "0", "cache_creation.input_tokens": "30"} {
		if got := a["gen_ai.usage."+k].IntValue; got != want {
			t.Errorf("usage %s=%q, want %q", k, got, want)
		}
		if _, ok := b["gen_ai.usage."+k]; strings.HasPrefix(k, "cache_") && ok {
			t.Errorf("absent cache count exported: %s", k)
		}
	}
}
