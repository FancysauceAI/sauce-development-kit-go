package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// ErrorKind classifies failed turns independently of provider wording.
type ErrorKind string

const (
	RateLimit        ErrorKind = "rate_limit"
	Authentication   ErrorKind = "authentication"
	ModelUnavailable ErrorKind = "model_unavailable"
	MaxTurns         ErrorKind = "max_turns"
	Refused          ErrorKind = "refused"
	MissingOutput    ErrorKind = "missing_output"
	SessionNotFound  ErrorKind = "session_not_found"
	ProcessExit      ErrorKind = "process_exit"
	Other            ErrorKind = "other"
)

// TurnError retains the provider message. A zero RetryAt means unknown.
type TurnError struct {
	Kind    ErrorKind
	Message string
	RetryAt time.Time
	cause   error
}

func (e *TurnError) Error() string {
	if e.Message == "" {
		return "agent: " + string(e.Kind)
	}
	return "agent: " + string(e.Kind) + ": " + e.Message
}
func (e *TurnError) Unwrap() error { return e.cause }

func turnError(err error, kind ErrorKind) error {
	var te *TurnError
	if err == nil || errors.As(err, &te) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return &TurnError{Kind: kind, Message: err.Error(), cause: err}
}

// Usage counts one model's work in this turn. InputTokens excludes cached
// reads and writes. CostUSD is nil when the provider supplied no cost.
type Usage struct {
	InputTokens, OutputTokens         int64
	CacheReadTokens, CacheWriteTokens int64
	CostUSD                           *float64
}

func compileSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	if raw == nil {
		return nil, nil
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, errors.New("agent: invalid JSON schema")
	}
	const id = "urn:agent:output"
	c := jsonschema.NewCompiler()
	// Do not resolve references by reading the host's filesystem or network.
	c.UseLoader(jsonschema.SchemeURLLoader{})
	if err = c.AddResource(id, doc); err != nil {
		return nil, err
	}
	return c.Compile(id)
}

func (r *Result) answer(schema *jsonschema.Schema, raw json.RawMessage) error {
	if schema == nil {
		return nil
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return &TurnError{Kind: MissingOutput, Message: "missing structured output"}
	}
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil || schema.Validate(v) != nil {
		return &TurnError{Kind: MissingOutput, Message: "output does not match the JSON schema"}
	}
	r.Output = slices.Clone(raw)
	return nil
}
