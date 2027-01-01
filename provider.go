package fancysauce

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

// InstrumentOpenAI wraps an OpenAI client's HTTP transport. A nil transport
// selects http.DefaultTransport. For streamed chat usage, request include_usage.
func (c *Client) InstrumentOpenAI(base http.RoundTripper, opts ...Attribution) http.RoundTripper {
	return c.instrument("openai", base, opts)
}

// InstrumentAnthropic wraps the HTTP transport for Anthropic Messages calls.
func (c *Client) InstrumentAnthropic(base http.RoundTripper, opts ...Attribution) http.RoundTripper {
	return c.instrument("anthropic", base, opts)
}

type providerTransport struct {
	client   *Client
	vendor   string
	base     http.RoundTripper
	defaults []Attribution
}

func (c *Client) instrument(vendor string, base http.RoundTripper, opts []Attribution) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	if previous, ok := base.(*providerTransport); ok && previous.vendor == vendor {
		base = previous.base
	}
	defaults := make([]Attribution, len(opts))
	for i, opt := range opts {
		defaults[i] = c.normalizeAttribution(opt)
	}
	return &providerTransport{c, vendor, base, defaults}
}

func (t *providerTransport) operation(req *http.Request) string {
	if req.Method != http.MethodPost {
		return ""
	}
	path := strings.TrimRight(req.URL.Path, "/")
	switch t.vendor {
	case "openai":
		switch {
		case strings.HasSuffix(path, "/chat/completions"), strings.HasSuffix(path, "/responses"):
			return "chat"
		case strings.HasSuffix(path, "/embeddings"):
			return "embeddings"
		case strings.HasSuffix(path, "/completions"):
			return "text_completion"
		}
	case "anthropic":
		if strings.HasSuffix(path, "/messages") {
			return "chat"
		}
	}
	return ""
}

// Bound inspection independently of the byte stream delivered to the caller.
// Discard an oversized JSON document or SSE event rather than parsing a prefix.
const providerCaptureLimit = 2 << 20

type captureBuffer struct {
	data     []byte
	overflow bool
}

func (b *captureBuffer) append(p []byte) {
	if b.overflow {
		return
	}
	if len(b.data)+len(p) > providerCaptureLimit {
		b.data = nil
		b.overflow = true
		return
	}
	b.data = append(b.data, p...)
}

// Transports may finish reading a request asynchronously, even after RoundTrip.
type requestCapture struct {
	io.ReadCloser
	mu sync.Mutex
	captureBuffer
}

func (r *requestCapture) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.mu.Lock()
	r.append(p[:n])
	r.mu.Unlock()
	return n, err
}

func (r *requestCapture) snapshot() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.data
}

func (t *providerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	op := t.operation(req)
	if op == "" || t.client.closed.Load() {
		return t.base.RoundTrip(req)
	}

	ctx := t.client.withProviderDefaults(req.Context(), t.defaults)
	capture := t.client.captureContent()
	attrs := map[string]any{"gen_ai.provider.name": t.vendor, "gen_ai.operation.name": op}
	var reader *requestCapture
	if req.Body != nil && req.Body != http.NoBody {
		if req.GetBody != nil {
			if body, err := req.GetBody(); err == nil && body != nil {
				raw, readErr := io.ReadAll(io.LimitReader(body, providerCaptureLimit+1))
				body.Close()
				if readErr == nil && len(raw) <= providerCaptureLimit {
					providerInput(raw, attrs, capture)
				}
			}
		} else {
			req = req.Clone(req.Context())
			reader = &requestCapture{ReadCloser: req.Body}
			req.Body = reader
		}
	}
	name := op
	if model, ok := attrs["gen_ai.request.model"].(string); ok {
		name += " " + model
	}
	span := t.client.startSpan(ctx, name, attrs)
	res, err := t.base.RoundTrip(req)
	meta := &providerOutput{attrs: make(map[string]any), capture: capture}
	if reader != nil {
		providerInput(reader.snapshot(), meta.attrs, capture)
	}
	if err != nil || res == nil {
		span.End(meta.attrs, errors.New("provider transport failed"))
		return res, err
	}
	meta.attrs["http.response.status_code"] = int64(res.StatusCode)
	if res.StatusCode >= 400 {
		span.End(meta.attrs, fmt.Errorf("provider HTTP %d", res.StatusCode))
		return res, nil
	}
	if res.Body == nil || res.Body == http.NoBody {
		span.End(meta.attrs, nil)
		return res, nil
	}

	stream := strings.HasPrefix(strings.ToLower(res.Header.Get("Content-Type")), "text/event-stream")
	body := &providerBody{ReadCloser: res.Body, stream: stream, output: meta, end: span.End}
	res.Body = body
	return res, nil
}

// Parse only the bytes the consumer actually reads. Close can interrupt a
// blocked Read, so neither operation holds the lock during provider I/O.
type providerBody struct {
	io.ReadCloser
	mu          sync.Mutex
	stream      bool
	line, event captureBuffer
	output      *providerOutput
	end         func(map[string]any, error)
}

func (b *providerBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.end != nil {
		if b.stream {
			b.feed(p[:n])
		} else {
			b.event.append(p[:n])
		}
		if err != nil {
			b.finish(err)
		}
	}
	return n, err
}

func (b *providerBody) Close() error {
	err := b.ReadCloser.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.end != nil {
		b.finish(err)
	}
	return err
}

func (b *providerBody) feed(data []byte) {
	for len(data) > 0 {
		line, rest, complete := bytes.Cut(data, []byte{'\n'})
		b.line.append(line)
		if !complete {
			return
		}
		data = rest
		raw := bytes.TrimSuffix(b.line.data, []byte{'\r'})
		switch {
		case b.line.overflow:
			b.event = captureBuffer{overflow: true}
		case len(raw) == 0:
			b.output.take(b.event.data)
			b.event = captureBuffer{}
		case bytes.HasPrefix(raw, []byte("data:")):
			b.event.append(bytes.TrimPrefix(raw[5:], []byte(" ")))
			b.event.append([]byte{'\n'})
		}
		b.line = captureBuffer{}
	}
}

func (b *providerBody) finish(err error) {
	if b.stream && len(b.line.data) > 0 {
		b.feed([]byte{'\n'})
	}
	b.output.take(b.event.data)
	if err == nil || err == io.EOF {
		err = b.output.failure
	} else {
		err = errors.New("provider response read failed")
	}
	b.end(b.output.attributes(), err)
	b.end = nil
	b.output = nil
	b.event = captureBuffer{}
}
