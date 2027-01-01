package fancysauce

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

type providerRoundTrip func(*http.Request) (*http.Response, error)

func (f providerRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestProviderInstrumentation(t *testing.T) {
	for _, tt := range []struct {
		vendor, path, input, output, streamType, model, reason string
	}{
		{"openai", "chat/completions", `{"model":"alpha","messages":[{"role":"user","content":"hello"}]}`,
			`{"id":"resp","model":"alpha","choices":[{"message":{"role":"assistant","content":"answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":17,"completion_tokens":3,"total_tokens":20}}`,
			"application/json", "alpha", "stop"},
		{"openai", "responses", `{"model":"beta","instructions":"guide","input":"hello"}`,
			`{"id":"resp","model":"beta","status":"completed","output":[{"role":"assistant","content":[{"type":"output_text","text":"answer"}]}],"usage":{"input_tokens":17,"output_tokens":3}}`,
			"application/json", "beta", "stop"},
		{"anthropic", "messages", `{"model":"gamma","system":"guide","max_tokens":100,"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}`,
			`{"id":"resp","model":"gamma","stop_reason":"end_turn","content":[{"type":"text","text":"answer"}],"usage":{"input_tokens":17,"output_tokens":3,"cache_creation_input_tokens":2,"cache_read_input_tokens":7}}`,
			"application/json", "gamma", "stop"},
		{"anthropic", "messages", `{"model":"gamma","system":"guide","messages":[{"role":"user","content":"hello"}],"stream":true}`,
			`event: message_start
data: {"type":"message_start","message":{"id":"resp","model":"gamma","usage":{"input_tokens":17,"output_tokens":0,"cache_creation_input_tokens":2,"cache_read_input_tokens":7}}}

data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"answer"}}

data: {"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":3}}

data: {"type":"message_stop"}

`, "text/event-stream", "gamma", "length"},
		{"openai", "chat/completions", `{"model":"delta","messages":[{"role":"user","content":"hello"}],"stream":true}`,
			`data: {"id":"resp","model":"delta","choices":[{"delta":{"content":"ans"}}]}

data: {"choices":[{"delta":{"content":"wer"},"finish_reason":"stop"}]}

data: {"choices":[],"usage":{"prompt_tokens":17,"completion_tokens":3}}

data: [DONE]

`, "text/event-stream; charset=utf-8", "delta", "stop"},
		{"openai", "responses", `{"model":"epsilon","input":"hello","stream":true}`,
			`data: {"type":"response.output_text.delta","delta":"answer"}

data: {"type":"response.completed","response":{"id":"resp","model":"epsilon","status":"completed","output":[{"content":[{"type":"output_text","text":"answer"}]}],"usage":{"input_tokens":17,"output_tokens":3}}}

`, "text/event-stream", "epsilon", "stop"},
	} {
		t.Run(tt.model+"/"+tt.reason, func(t *testing.T) {
			c, receive := providerReceiver(t, ContentFull)
			ctx := c.Attribute(t.Context(), Attribution{"customer": "scope"})
			ctx = c.Override(ctx, Attribution{"feature": "call"})
			req, err := http.NewRequestWithContext(ctx, "POST", "https://provider.example/v1/"+tt.path, strings.NewReader(tt.input))
			if err != nil {
				t.Fatal(err)
			}
			if tt.model == "gamma" {
				req.GetBody = nil
			}
			response := strings.ReplaceAll(tt.output, "\n", "\r\n")
			base := providerRoundTrip(func(r *http.Request) (*http.Response, error) {
				raw, err := io.ReadAll(r.Body)
				r.Body.Close()
				if err != nil || string(raw) != tt.input || r.Header.Get("Authorization") != "" {
					t.Error("changed provider request")
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {tt.streamType}}, Body: io.NopCloser(strings.NewReader(response))}, nil
			})
			instrument := c.InstrumentOpenAI
			if tt.vendor == "anthropic" {
				instrument = c.InstrumentAnthropic
			}
			defaults := Attribution{"customer": "client", "feature": "instance"}
			transport := instrument(instrument(base), defaults)
			defaults["customer"] = "changed"
			res, err := transport.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			var got strings.Builder
			var p [3]byte
			for {
				n, err := res.Body.Read(p[:])
				got.Write(p[:n])
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := res.Body.Close(); err != nil || got.String() != response {
				t.Fatal("changed provider response")
			}
			attrs := receive()
			for k, want := range map[string]string{
				"gen_ai.operation.name": "chat", "gen_ai.provider.name": tt.vendor,
				"gen_ai.request.model": tt.model, "gen_ai.response.model": tt.model, "gen_ai.response.id": "resp",
				"gen_ai.usage.input_tokens": "17", "gen_ai.usage.output_tokens": "3", "gen_ai.usage.total_tokens": "20",
				"fancysauce.attribution.customer": "client", "fancysauce.attribution.feature": "call",
			} {
				if attrs[k] != want {
					t.Errorf("%s = %q, want %q", k, attrs[k], want)
				}
			}
			if tt.vendor == "anthropic" && (attrs["gen_ai.usage.cache_read.input_tokens"] != "7" || attrs["gen_ai.usage.cache_creation.input_tokens"] != "2" || !strings.Contains(attrs["gen_ai.system_instructions"], "guide")) {
				t.Fatal("missing system or cache usage")
			}
			assertMessage(t, attrs["gen_ai.input.messages"], `[{"role":"user","parts":[{"type":"text","content":"hello"}]}]`)
			assertMessage(t, attrs["gen_ai.output.messages"], `[{"role":"assistant","finish_reason":"`+tt.reason+`","parts":[{"type":"text","content":"answer"}]}]`)
		})
	}
}

func assertMessage(t *testing.T, got, want string) {
	t.Helper()
	var a, b any
	if json.Unmarshal([]byte(got), &a) != nil || json.Unmarshal([]byte(want), &b) != nil || !reflect.DeepEqual(a, b) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func providerReceiver(t *testing.T, mode ContentMode) (*Client, func() map[string]string) {
	t.Helper()
	payloads := make(chan []byte, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		body, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		defer body.Close()
		raw, err := io.ReadAll(body)
		if err != nil {
			t.Error(err)
		}
		if strings.Contains(string(raw), "private-canary") {
			t.Error("unexpected sensitive text")
		}
		payloads <- raw
		w.WriteHeader(200)
	}))
	t.Cleanup(server.Close)
	c, err := Init(Config{APIKey: "fs_test_offline", Endpoint: server.URL, Content: mode})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Shutdown(context.Background()) })
	return c, func() map[string]string {
		t.Helper()
		if err := c.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(payloads) != 1 {
			t.Fatalf("expected one trace delivery, got %d", len(payloads))
		}
		var export struct {
			ResourceSpans []struct {
				ScopeSpans []struct {
					Spans []struct {
						Attributes []struct {
							Key   string
							Value map[string]any
						}
					}
				}
			}
		}
		if err := json.Unmarshal(<-payloads, &export); err != nil {
			t.Fatal(err)
		}
		if len(export.ResourceSpans) != 1 || len(export.ResourceSpans[0].ScopeSpans) != 1 || len(export.ResourceSpans[0].ScopeSpans[0].Spans) != 1 {
			t.Fatal("expected exactly one span")
		}
		attrs := map[string]string{}
		for _, kv := range export.ResourceSpans[0].ScopeSpans[0].Spans[0].Attributes {
			for _, v := range kv.Value {
				attrs[kv.Key] = fmt.Sprint(v)
			}
		}
		return attrs
	}
}

func TestProviderErrorsAndPrivacy(t *testing.T) {
	for _, failure := range []string{"transport", "status", "none"} {
		t.Run(failure, func(t *testing.T) {
			c, receive := providerReceiver(t, ContentNone)
			upstream := errors.New("private-canary")
			base := providerRoundTrip(func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				if failure == "transport" {
					return nil, upstream
				}
				status := 200
				if failure == "status" {
					status = 429
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(`{"id":"resp","content":[{"type":"text","text":"private-canary"}]}`))}, nil
			})
			req, _ := http.NewRequest("POST", "https://provider.example/v1/messages", strings.NewReader(`{"model":"test","system":"private-canary","messages":[{"role":"user","content":"private-canary"}]}`))
			res, err := c.InstrumentAnthropic(base).RoundTrip(req)
			if failure == "transport" {
				if err != upstream {
					t.Fatalf("unexpected error: %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, res.Body)
				res.Body.Close()
			}
			attrs := receive()
			if failure == "status" && attrs["http.response.status_code"] != "429" {
				t.Error("status not captured")
			}
			if failure == "none" && attrs["gen_ai.response.id"] != "resp" {
				t.Error("response id not captured")
			}
		})
	}
}

func TestProviderStreamClose(t *testing.T) {
	c, receive := providerReceiver(t, ContentFull)
	frames := "data: " + strings.Repeat("x", providerCaptureLimit+1) + "\n\n" +
		"data: {\"model\":\"alpha\",\"usage\":{\"prompt_tokens\":10},\n" +
		"data: \"choices\":[{\"delta\":{\"content\":\"seen\"}}]}\n\n"
	source := strings.NewReader(frames + "data: {\"choices\":[{\"delta\":{\"content\":\"private-canary\"}}]}\n\n")
	base := providerRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(source)}, nil
	})
	req, _ := http.NewRequest("POST", "https://provider.example/v1/chat/completions", nil)
	res, err := c.InstrumentOpenAI(base).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if source.Len() <= len(frames) {
		t.Fatal("transport eagerly read the provider stream")
	}
	if _, err := io.CopyN(io.Discard, res.Body, int64(len(frames))); err != nil {
		t.Fatal(err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatal(err)
	}
	attrs := receive()
	if source.Len() == 0 || attrs["gen_ai.usage.input_tokens"] != "10" || !strings.Contains(attrs["gen_ai.output.messages"], "seen") {
		t.Fatal("expected only the complete event read by the application")
	}
}

func TestProviderIgnoresUnrelatedRequests(t *testing.T) {
	c, err := Init(Config{APIKey: "fs_test_offline", Endpoint: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Shutdown(t.Context())
	req, _ := http.NewRequest("POST", "https://provider.example/v1/files", strings.NewReader("private-canary"))
	req.GetBody = func() (io.ReadCloser, error) { t.Fatal("unexpected inspection"); return nil, nil }
	res := &http.Response{StatusCode: 200, Body: http.NoBody}
	base := providerRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r != req {
			t.Fatal("unrelated request was wrapped")
		}
		r.Body.Close()
		return res, nil
	})
	got, err := c.InstrumentOpenAI(base).RoundTrip(req)
	if err != nil || got != res {
		t.Errorf("unexpected response: %v", err)
	}
}

func TestProviderEmbeddings(t *testing.T) {
	c, receive := providerReceiver(t, ContentNone)
	base := providerRoundTrip(func(r *http.Request) (*http.Response, error) {
		r.Body.Close()
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"object":"list","model":"embed","data":[{"embedding":[0.2,0.1]}],"usage":{"prompt_tokens":2,"total_tokens":2}}`))}, nil
	})
	req, _ := http.NewRequest("POST", "https://provider.example/v1/embeddings", strings.NewReader(`{"model":"embed","input":"private-canary"}`))
	res, err := c.InstrumentOpenAI(base).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	attrs := receive()
	if attrs["gen_ai.operation.name"] != "embeddings" || attrs["gen_ai.usage.input_tokens"] != "2" || attrs["gen_ai.usage.output_tokens"] != "" {
		t.Error("expected input-only embeddings usage")
	}
}

func TestProviderOpenAICacheTiers(t *testing.T) {
	for _, raw := range []string{
		`{"usage":{"prompt_tokens":17,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":12},"total_tokens":20}}`,
		`{"usage":{"input_tokens":17,"output_tokens":3,"input_tokens_details":{"cached_tokens":12}}}`,
	} {
		o := providerOutput{attrs: map[string]any{}}
		o.take([]byte(raw))
		a := o.attributes()
		if a["gen_ai.usage.input_tokens"] != int64(5) || a["gen_ai.usage.cache_read.input_tokens"] != int64(12) || a["gen_ai.usage.total_tokens"] != int64(20) {
			t.Fatalf("invalid OpenAI tiers: %v", a)
		}
	}
}

func TestProviderStreamingTools(t *testing.T) {
	for provider, frames := range map[string][]string{
		"chat": {
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"id","function":{"name":"lookup","arguments":"{\"key\":"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}]}`,
		},
		"messages": {
			`{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"id","name":"lookup","input":{}}}`,
			`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"key\":"}}`,
			`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"1}"}}`,
			`{"type":"message_delta","delta":{"stop_reason":"tool_use"}}`,
		},
		"responses": {
			`{"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","call_id":"id","name":"lookup","arguments":"{\"key\":1}"}]}}`,
		},
	} {
		t.Run(provider, func(t *testing.T) {
			for _, capture := range []bool{true, false} {
				o := providerOutput{attrs: map[string]any{}, capture: capture}
				for _, raw := range frames {
					o.take([]byte(raw))
				}
				got := o.attributes()["gen_ai.output.messages"]
				if !capture {
					if got != nil {
						t.Error("captured tool arguments with content disabled")
					}
					continue
				}
				reason := "tool_call"
				if provider == "responses" {
					reason = "stop"
				}
				assertMessage(t, fmt.Sprint(got), `[{"role":"assistant","finish_reason":"`+reason+`","parts":[{"type":"tool_call","name":"lookup","id":"id","arguments":{"key":1}}]}]`)
			}
		})
	}
}
