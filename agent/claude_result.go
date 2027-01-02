package agent

import (
	"encoding/json"
	"strings"
	"time"
)

type claudeResult struct {
	Structured json.RawMessage `json:"structured_output"`
	Errors     []string
	Status     int    `json:"api_error_status"`
	APIError   string `json:"api_error"`
	ErrorType  string `json:"api_error_type"`
	Startup    string `json:"startup_failure_reason"`
	Stop       string `json:"stop_reason"`
}

func (r claudeResult) failure(f claudeFrame, retryAt time.Time) error {
	if !f.Error && f.Subtype == "success" && r.Stop != "refusal" {
		return nil
	}
	e := &TurnError{Message: f.Result, Kind: Other}
	if e.Message == "" {
		e.Message = strings.Join(r.Errors, "\n")
	}
	switch {
	case r.Startup == "resume_target_not_found":
		e.Kind = SessionNotFound
	case f.Subtype == "error_max_turns":
		e.Kind = MaxTurns
	case f.Subtype == "error_max_structured_output_retries":
		e.Kind = MissingOutput
	case r.Status == 429 || r.ErrorType == "rate_limit_error":
		e.Kind, e.RetryAt = RateLimit, retryAt
	case r.APIError == "no_credential" || r.Status == 401 || r.ErrorType == "authentication_error":
		e.Kind = Authentication
	case r.Status == 404 || r.ErrorType == "not_found_error":
		e.Kind = ModelUnavailable
	case r.Stop == "refusal" || r.Status == 403 || r.ErrorType == "permission_error":
		e.Kind = Refused
	}
	return e
}
