package agent

import (
	"encoding/json"
	"time"
)

type codexAnswer struct {
	text  string
	final bool
}

func (a *codexAnswer) add(item codexItem) {
	if item.Type != "agentMessage" {
		return
	}
	switch item.Phase {
	case "final_answer":
		a.text, a.final = item.Text, true
	case "":
		if !a.final {
			a.text = item.Text
		}
	}
}

type codexError struct {
	Message        string
	CodexErrorInfo json.RawMessage
}

func (c *codexError) failure(retryAt time.Time) error {
	e := &TurnError{Kind: Other}
	if c == nil {
		return e
	}
	e.Message = c.Message
	var code string
	if json.Unmarshal(c.CodexErrorInfo, &code) == nil {
		switch code {
		case "usageLimitExceeded", "rateLimitExceeded", "sessionBudgetExceeded":
			e.Kind = RateLimit
		case "unauthorized":
			e.Kind = Authentication
		case "modelNotFound", "flexUnavailable":
			e.Kind = ModelUnavailable
		case "cyberPolicy", "misalignmentPolicyViolation", "tooManyDenials", "inferenceHookDenied":
			e.Kind = Refused
		}
	} else {
		var variants map[string]struct{ HTTPStatusCode int }
		if json.Unmarshal(c.CodexErrorInfo, &variants) == nil {
			for _, v := range variants {
				switch v.HTTPStatusCode {
				case 429:
					e.Kind = RateLimit
				case 401:
					e.Kind = Authentication
				case 403:
					e.Kind = Refused
				}
			}
		}
	}
	if e.Kind == RateLimit {
		e.RetryAt = retryAt
	}
	return e
}
