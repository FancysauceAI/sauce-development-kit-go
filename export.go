package fancysauce

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const maxContentBytes = 256 << 10

type keyValue struct {
	Key   string         `json:"key"`
	Value map[string]any `json:"value"`
}

type wireSpan struct {
	Scope      string     `json:"-"`
	TraceID    string     `json:"traceId"`
	SpanID     string     `json:"spanId"`
	Parent     string     `json:"parentSpanId,omitempty"`
	Name       string     `json:"name"`
	Kind       int        `json:"kind"`
	Start      int64      `json:"startTimeUnixNano,string"`
	End        int64      `json:"endTimeUnixNano,string"`
	Attributes []keyValue `json:"attributes"`
	Status     struct {
		Code int `json:"code"`
	} `json:"status"`
}

func newWireSpan(tid trace.TraceID, sid trace.SpanID, name string, start, end time.Time, attrs map[string]any) wireSpan {
	return wireSpan{TraceID: tid.String(), SpanID: sid.String(), Name: name, Kind: 3, Start: start.UnixNano(), End: end.UnixNano(), Attributes: wireAttributes(attrs)}
}

func wireValue(value any) map[string]any {
	switch v := value.(type) {
	case string:
		return map[string]any{"stringValue": v}
	case bool:
		return map[string]any{"boolValue": v}
	case int:
		return map[string]any{"intValue": strconv.Itoa(v)}
	case int64:
		return map[string]any{"intValue": strconv.FormatInt(v, 10)}
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			return map[string]any{"doubleValue": v}
		}
	case []string:
		return wireArray(v)
	case []int64:
		return wireArray(v)
	case []float64:
		return wireArray(v)
	case []bool:
		return wireArray(v)
	}
	return nil
}

func wireArray[T any](values []T) map[string]any {
	out := make([]map[string]any, 0, len(values))
	for _, v := range values {
		if item := wireValue(v); item != nil {
			out = append(out, item)
		}
	}
	return map[string]any{"arrayValue": map[string]any{"values": out}}
}

func wireAttributes(attrs map[string]any) []keyValue {
	out := make([]keyValue, 0, len(attrs))
	for key, value := range attrs {
		if v := wireValue(value); v != nil {
			out = append(out, keyValue{key, v})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func (c *Client) serialized(key string, raw any) (value string, ok bool) {
	if c.content == ContentNone {
		return "", false
	}
	value, isString := raw.(string)
	if !isString {
		b, err := json.Marshal(raw)
		if err != nil {
			return "", false
		}
		value = string(b)
	}
	if c.redact != nil {
		defer func() {
			if recover() != nil {
				value = ""
				ok = false
				c.warn("redactor panicked, dropping content")
			}
		}()
		out, err := c.redact(value, key)
		if err != nil || !utf8.ValidString(out) {
			c.warn("redaction failed, dropping content")
			return "", false
		}
		value = out
	}
	return value, true
}

func (c *Client) sanitize(attrs map[string]any) {
	delete(attrs, "fancysauce.content.bytes")
	delete(attrs, "fancysauce.content.truncated")
	total, exported := 0, false
	for _, k := range []string{"gen_ai.input.messages", "gen_ai.output.messages", "gen_ai.system_instructions"} {
		raw, exists := attrs[k]
		if !exists {
			continue
		}
		delete(attrs, k)
		value, ok := c.serialized(k, raw)
		if !ok {
			continue
		}
		if len(value) > maxContentBytes {
			n := maxContentBytes
			for n > 0 && !utf8.RuneStart(value[n]) {
				n--
			}
			value = value[:n]
			attrs["fancysauce.content.truncated"] = true
		}
		attrs[k] = value
		total += len(value)
		exported = true
	}
	if exported {
		attrs["fancysauce.content.bytes"] = total
	}
}

type spanExporter struct{ client *Client }

func (spanExporter) Shutdown(context.Context) error { return nil }

func (e spanExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	records := make([]wireSpan, 0, len(spans))
	for _, s := range spans {
		attrs := map[string]any{}
		for _, v := range s.Attributes() {
			attrs[string(v.Key)] = v.Value.AsInterface()
		}
		e.client.sanitize(attrs)
		sc := s.SpanContext()
		record := newWireSpan(sc.TraceID(), sc.SpanID(), s.Name(), s.StartTime(), s.EndTime(), attrs)
		record.Scope = s.InstrumentationScope().Name
		record.Kind = int(s.SpanKind())
		if parent := s.Parent(); parent.IsValid() {
			record.Parent = parent.SpanID().String()
		}
		switch s.Status().Code {
		case codes.Ok:
			record.Status.Code = 1
		case codes.Error:
			record.Status.Code = 2
		}
		records = append(records, record)
	}
	return e.client.export(ctx, records)
}

func (c *Client) export(ctx context.Context, spans []wireSpan) error {
	if len(spans) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return c.postSpans(ctx, spans)
}

func tooLarge(err error) bool {
	var status *HTTPError
	return errors.As(err, &status) && status.StatusCode == 413
}

func (c *Client) postSpans(ctx context.Context, spans []wireSpan) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload := map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": c.resource},
		"scopeSpans": []any{map[string]any{"scope": map[string]string{"name": spans[0].Scope}, "spans": spans}},
	}}}
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	if err := json.NewEncoder(z).Encode(payload); err != nil {
		return err
	}
	if err := z.Close(); err != nil {
		return err
	}
	err := c.post(ctx, "/v1/traces", buf.Bytes(), true)
	if !tooLarge(err) || len(spans) == 1 {
		return err
	}
	mid := (len(spans) + 1) / 2
	first := c.postSpans(ctx, spans[:mid])
	if first != nil && !tooLarge(first) {
		return first
	}
	second := c.postSpans(ctx, spans[mid:])
	if first != nil {
		return first
	}
	return second
}
