package fancysauce

import (
	"encoding/json"
	"errors"
	"strings"
)

type providerToolCall struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type providerMessage struct {
	Role       string             `json:"role"`
	Content    any                `json:"content"`
	ToolCalls  []providerToolCall `json:"tool_calls"`
	ToolCallID string             `json:"tool_call_id"`
	Type       string             `json:"type"`
	Name       string             `json:"name"`
	CallID     string             `json:"call_id"`
	Arguments  string             `json:"arguments"`
}

type contentPart map[string]any
type contentMessage struct {
	Role   string        `json:"role"`
	Finish string        `json:"finish_reason,omitempty"`
	Parts  []contentPart `json:"parts"`
}

func textPart(s string) contentPart { return contentPart{"type": "text", "content": s} }

func contentParts(raw any) []contentPart {
	var parts []contentPart
	switch content := raw.(type) {
	case string:
		parts = append(parts, textPart(content))
	case []any:
		for _, item := range content {
			block, _ := item.(map[string]any)
			switch block["type"] {
			case "text", "input_text", "output_text":
				if s, ok := block["text"].(string); ok {
					parts = append(parts, textPart(s))
				}
			case "tool_use":
				parts = append(parts, contentPart{"type": "tool_call", "id": block["id"], "name": block["name"], "arguments": block["input"]})
			case "tool_result":
				parts = append(parts, contentPart{"type": "tool_call_response", "id": block["tool_use_id"], "response": block["content"]})
			}
		}
	}
	return parts
}

func toolPart(id, name, arguments string) contentPart {
	var args any
	if json.Unmarshal([]byte(arguments), &args) != nil {
		args = arguments
	}
	return contentPart{"type": "tool_call", "id": id, "name": name, "arguments": args}
}

func (m providerMessage) parts() []contentPart {
	if m.Type == "function_call" {
		return []contentPart{toolPart(m.CallID, m.Name, m.Arguments)}
	}
	if m.Role == "tool" {
		return []contentPart{{"type": "tool_call_response", "id": m.ToolCallID, "response": m.Content}}
	}
	parts := contentParts(m.Content)
	for _, tc := range m.ToolCalls {
		parts = append(parts, toolPart(tc.ID, tc.Function.Name, tc.Function.Arguments))
	}
	return parts
}

func encodeContent(v any) string {
	buf, _ := json.Marshal(v)
	return string(buf)
}

func providerInput(raw []byte, attrs map[string]any, capture bool) {
	var req struct {
		Model         string          `json:"model"`
		MaxTokens     *int64          `json:"max_tokens"`
		MaxOutput     *int64          `json:"max_output_tokens"`
		MaxCompletion *int64          `json:"max_completion_tokens"`
		Temperature   *float64        `json:"temperature"`
		TopP          *float64        `json:"top_p"`
		Messages      json.RawMessage `json:"messages"`
		Input         json.RawMessage `json:"input"`
		Prompt        json.RawMessage `json:"prompt"`
		System        json.RawMessage `json:"system"`
		Instructions  json.RawMessage `json:"instructions"`
	}
	if json.Unmarshal(raw, &req) != nil {
		return
	}
	if req.Model != "" {
		attrs["gen_ai.request.model"] = req.Model
	}
	for _, max := range []*int64{req.MaxTokens, req.MaxOutput, req.MaxCompletion} {
		if max != nil {
			attrs["gen_ai.request.max_tokens"] = *max
			break
		}
	}
	if req.Temperature != nil {
		attrs["gen_ai.request.temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		attrs["gen_ai.request.top_p"] = *req.TopP
	}
	if !capture {
		return
	}
	if len(req.System) == 0 {
		req.System = req.Instructions
	}
	var system any
	if json.Unmarshal(req.System, &system) == nil {
		if parts := contentParts(system); len(parts) > 0 {
			attrs["gen_ai.system_instructions"] = encodeContent(parts)
		}
	}
	if len(req.Messages) == 0 {
		req.Messages = req.Input
	}
	if len(req.Messages) == 0 {
		req.Messages = req.Prompt
	}
	var messages []providerMessage
	if json.Unmarshal(req.Messages, &messages) != nil {
		var str string
		if json.Unmarshal(req.Messages, &str) != nil {
			return
		}
		messages = []providerMessage{{Role: "user", Content: str}}
	}
	var inputs []contentMessage
	for _, msg := range messages {
		if parts := msg.parts(); len(parts) > 0 {
			inputs = append(inputs, contentMessage{Role: msg.Role, Parts: parts})
		}
	}
	if len(inputs) > 0 {
		attrs["gen_ai.input.messages"] = encodeContent(inputs)
	}
}

type inputTokenDetails struct {
	Cached *int64 `json:"cached_tokens"`
}

type providerUsage struct {
	PromptDetails inputTokenDetails `json:"prompt_tokens_details"`
	InputDetails  inputTokenDetails `json:"input_tokens_details"`
	Input         *int64            `json:"input_tokens"`
	Prompt        *int64            `json:"prompt_tokens"`
	Output        *int64            `json:"output_tokens"`
	Completion    *int64            `json:"completion_tokens"`
	Total         *int64            `json:"total_tokens"`
	Read          *int64            `json:"cache_read_input_tokens"`
	Create        *int64            `json:"cache_creation_input_tokens"`
}

func (u providerUsage) apply(attrs map[string]any) {
	if u.Input == nil {
		u.Input = u.Prompt
	}
	if u.Output == nil {
		u.Output = u.Completion
	}
	// OpenAI includes cache reads in prompt and input counts. The ingest
	// prices and sums these as separate tiers. Anthropic already splits them.
	cached := u.InputDetails.Cached
	if cached == nil {
		cached = u.PromptDetails.Cached
	}
	if cached != nil && u.Input != nil && *cached >= 0 && *cached <= *u.Input && *u.Input <= 10_000_000_000 {
		fresh := *u.Input - *cached
		if u.Total == nil && u.Output != nil && *u.Output >= 0 && *u.Output <= 10_000_000_000 {
			total := *u.Input + *u.Output
			u.Total = &total
		}
		u.Read = cached
		u.Input = &fresh
	}
	for key, count := range map[string]*int64{
		"input_tokens": u.Input, "output_tokens": u.Output, "total_tokens": u.Total,
		"cache_read.input_tokens": u.Read, "cache_creation.input_tokens": u.Create,
	} {
		if count != nil && *count >= 0 && *count <= 10_000_000_000 {
			attrs["gen_ai.usage."+key] = *count
		}
	}
}

type providerEvent struct {
	Index int `json:"index"`
	Block struct {
		Type string `json:"type"`
		Name string `json:"name"`
		ID   string `json:"id"`
		Text string `json:"text"`
	} `json:"content_block"`
	Type     string            `json:"type"`
	ID       string            `json:"id"`
	Model    string            `json:"model"`
	Status   string            `json:"status"`
	Stop     string            `json:"stop_reason"`
	Usage    *providerUsage    `json:"usage"`
	Message  *providerEvent    `json:"message"`
	Response *providerEvent    `json:"response"`
	Delta    json.RawMessage   `json:"delta"`
	Content  any               `json:"content"`
	Output   []providerMessage `json:"output"`
	Choices  []struct {
		Message providerMessage `json:"message"`
		Delta   providerMessage `json:"delta"`
		Text    string          `json:"text"`
		Finish  string          `json:"finish_reason"`
	} `json:"choices"`
	Incomplete struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
}

type toolStream struct {
	id, name  string
	arguments strings.Builder
}

type providerOutput struct {
	tools     map[int]*toolStream
	toolOrder []int
	toolBytes int
	attrs     map[string]any
	capture   bool
	failure   error
	finish    string
	parts     []contentPart
	text      strings.Builder
}

func (o *providerOutput) appendText(s string) {
	if o.capture && o.text.Len() < providerCaptureLimit {
		o.text.WriteString(s[:min(len(s), providerCaptureLimit-o.text.Len())])
	}
}

func (o *providerOutput) appendTool(index int, id, name, args string) {
	if !o.capture {
		return
	}
	if o.tools == nil {
		o.tools = make(map[int]*toolStream)
	}
	tool := o.tools[index]
	if tool == nil {
		if len(o.tools) >= 128 {
			return
		}
		tool = &toolStream{}
		o.tools[index] = tool
		o.toolOrder = append(o.toolOrder, index)
	}
	o.toolBytes += len(id) + len(name) + len(args)
	if o.toolBytes > providerCaptureLimit {
		return
	}
	if id != "" {
		tool.id = id
	}
	if name != "" {
		tool.name = name
	}
	tool.arguments.WriteString(args)
}

func (o *providerOutput) take(raw []byte) {
	if len(raw) == 0 {
		return
	}
	var e providerEvent
	if json.Unmarshal(raw, &e) != nil {
		return
	}
	switch e.Type {
	case "error", "response.failed":
		o.failure = errors.New("provider stream failed")
	case "response.output_text.delta":
		var delta string
		if o.capture && json.Unmarshal(e.Delta, &delta) == nil {
			o.appendText(delta)
		}
		return
	case "content_block_start":
		if e.Block.Type == "tool_use" {
			o.appendTool(e.Index, e.Block.ID, e.Block.Name, "")
		} else if e.Block.Type == "text" {
			o.appendText(e.Block.Text)
		}
	case "content_block_delta", "message_delta":
		var delta struct {
			Text        string `json:"text"`
			Stop        string `json:"stop_reason"`
			PartialJSON string `json:"partial_json"`
		}
		if json.Unmarshal(e.Delta, &delta) == nil {
			o.appendText(delta.Text)
			if delta.PartialJSON != "" {
				o.appendTool(e.Index, "", "", delta.PartialJSON)
			}
			e.Stop = delta.Stop
		}
	case "message_start":
		if e.Message != nil {
			e = *e.Message
		}
	}
	if e.Response != nil {
		e = *e.Response
	}
	if e.Model != "" {
		o.attrs["gen_ai.response.model"] = e.Model
	}
	if e.ID != "" {
		o.attrs["gen_ai.response.id"] = e.ID
	}
	if e.Usage != nil {
		e.Usage.apply(o.attrs)
	}
	switch e.Status {
	case "completed":
		e.Stop = "stop"
	case "failed", "cancelled":
		o.failure = errors.New("provider response failed")
		e.Stop = "error"
	case "incomplete":
		e.Stop = e.Incomplete.Reason
	}
	if len(e.Choices) > 0 {
		first := e.Choices[0]
		e.Stop = first.Finish
		if o.capture {
			if delta, ok := first.Delta.Content.(string); ok {
				o.appendText(delta)
			}
			o.appendText(first.Text)
			for _, tc := range first.Delta.ToolCalls {
				o.appendTool(tc.Index, tc.ID, tc.Function.Name, tc.Function.Arguments)
			}
			if parts := first.Message.parts(); len(parts) > 0 {
				o.parts = parts
			}
		}
	}
	if e.Stop != "" {
		switch e.Stop {
		case "end_turn", "stop_sequence":
			o.finish = "stop"
		case "max_tokens", "max_output_tokens":
			o.finish = "length"
		case "tool_use", "tool_calls", "function_call":
			o.finish = "tool_call"
		case "stop", "length", "content_filter", "error", "pause_turn", "refusal":
			o.finish = e.Stop
		default:
			o.finish = "other"
		}
	}
	if o.capture {
		if e.Content != nil {
			o.parts = contentParts(e.Content)
		}
		if len(e.Output) > 0 {
			o.parts = nil
			for _, msg := range e.Output {
				o.parts = append(o.parts, msg.parts()...)
			}
		}
	}
}

func (o *providerOutput) attributes() map[string]any {
	input, hasInput := o.attrs["gen_ai.usage.input_tokens"].(int64)
	output, hasOutput := o.attrs["gen_ai.usage.output_tokens"].(int64)
	if hasInput && hasOutput && o.attrs["gen_ai.usage.total_tokens"] == nil {
		o.attrs["gen_ai.usage.total_tokens"] = input + output
	}
	if o.finish != "" {
		o.attrs["gen_ai.response.finish_reasons"] = []string{o.finish}
	}
	if len(o.parts) == 0 && o.text.Len() > 0 {
		o.parts = []contentPart{textPart(o.text.String())}
	}
	if o.toolBytes <= providerCaptureLimit {
		for _, index := range o.toolOrder {
			tool := o.tools[index]
			if tool.name == "" {
				continue
			}
			args := tool.arguments.String()
			if args == "" {
				args = "{}"
			}
			o.parts = append(o.parts, toolPart(tool.id, tool.name, args))
		}
	}
	if len(o.parts) > 0 {
		o.attrs["gen_ai.output.messages"] = encodeContent([]contentMessage{{Role: "assistant", Finish: o.finish, Parts: o.parts}})
	}
	return o.attrs
}
