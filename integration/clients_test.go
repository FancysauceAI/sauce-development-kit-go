package integration_test

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
	"github.com/anthropics/anthropic-sdk-go"
	anthropicopts "github.com/anthropics/anthropic-sdk-go/option"
	"github.com/openai/openai-go/v3"
	openaiopts "github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/responses"
)

func TestOfficialClients(t *testing.T) {
	received := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/v1/traces" && strings.Contains(r.Header.Get("Authorization"), "fs_test_offline") {
			t.Error("provider received ingest key")
		}
		switch r.URL.Path {
		case "/v1/responses":
			io.WriteString(w, `{"id":"resp_1","object":"response","status":"completed","model":"model-a","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"reply-a"}]}],"usage":{"input_tokens":11,"output_tokens":3}}`)
		case "/v1/messages":
			io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","model":"model-b","content":[{"type":"text","text":"reply-b"}],"usage":{"input_tokens":7,"output_tokens":2},"stop_reason":"end_turn"}`)
		case "/v1/traces":
			if r.Header.Get("Authorization") != "Bearer fs_test_offline" {
				t.Error("wrong ingest credential")
			}
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			defer gz.Close()
			b, err := io.ReadAll(gz)
			if err != nil {
				t.Error(err)
				return
			}
			received <- string(b)
			io.WriteString(w, "{}")
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	c, err := fs.Init(fs.Config{APIKey: "fs_test_offline", Endpoint: server.URL, Name: "example", Content: fs.ContentNone})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Shutdown(context.Background())
	ctx := c.Attribute(t.Context(), fs.Attribution{"customer": "sample"})
	o := openai.NewClient(openaiopts.WithAPIKey("example-key"), openaiopts.WithBaseURL(server.URL+"/v1/"), openaiopts.WithMaxRetries(0), openaiopts.WithHTTPClient(&http.Client{Transport: c.InstrumentOpenAI(nil)}))
	a := anthropic.NewClient(anthropicopts.WithAPIKey("example-key"), anthropicopts.WithBaseURL(server.URL+"/"), anthropicopts.WithMaxRetries(0), anthropicopts.WithHTTPClient(&http.Client{Transport: c.InstrumentAnthropic(nil)}))
	response, err := o.Responses.New(ctx, responses.ResponseNewParams{Model: "model-a", Input: responses.ResponseNewParamsInputUnion{OfString: openai.String("private prompt")}})
	if err != nil {
		t.Fatal(err)
	}
	if response.OutputText() != "reply-a" {
		t.Error("OpenAI response changed")
	}
	msg, err := a.Messages.New(ctx, anthropic.MessageNewParams{Model: "model-b", MaxTokens: 16, Messages: []anthropic.MessageParam{anthropic.NewUserMessage(anthropic.NewTextBlock("private prompt"))}})
	if err != nil {
		t.Fatal(err)
	}
	if len(msg.Content) != 1 || msg.Content[0].Text != "reply-b" {
		t.Error("Anthropic response changed")
	}
	if err := c.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	var body string
	for len(received) > 0 {
		body += <-received
	}
	for _, k := range []string{"resp_1", "msg_1", "model-a", "model-b", "openai", "anthropic", "sample", "gen_ai.usage.input_tokens"} {
		if !strings.Contains(body, k) {
			t.Errorf("missing %s in exported spans", k)
		}
	}
	for _, k := range []string{"private prompt", "reply-a", "reply-b", "example-key", "fs_test_offline"} {
		if strings.Contains(body, k) {
			t.Error("unexpected content in telemetry")
		}
	}
}
