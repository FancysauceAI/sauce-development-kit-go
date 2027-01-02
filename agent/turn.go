package agent

import (
	"context"
	"errors"
	"time"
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
