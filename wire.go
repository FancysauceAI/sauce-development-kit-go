package fancysauce

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
)

type Batch struct {
	Events   []Event    `json:"events"`
	Evidence []Evidence `json:"evidence"`
}

type Scope struct {
	TenantID      string `json:"tenantId"`
	IntegrationID string `json:"integrationId"`
	Host          string `json:"host"`
}

type Event struct {
	Scope
	Version     int         `json:"v"`
	EventKey    string      `json:"eventKey"`
	Observation Observation `json:"observation"`
}

type Observation struct {
	JobID        string    `json:"jobId"`
	StepID       string    `json:"stepId"`
	ParentStepID string    `json:"parentStepId,omitempty"`
	Attempt      int       `json:"attempt"`
	Status       string    `json:"status"`
	Role         string    `json:"role"`
	StartedAt    time.Time `json:"startedAt,omitzero"`
	EndedAt      time.Time `json:"endedAt,omitzero"`
	Links        []Link    `json:"links,omitempty"`
}

type Link struct {
	Kind          string `json:"kind"`
	IntegrationID string `json:"integrationId,omitempty"`
	Host          string `json:"host,omitempty"`
	ExecutionID   string `json:"executionId,omitempty"`
	Source        string `json:"source,omitempty"`
	InstallID     string `json:"installId,omitempty"`
	ID            string `json:"id,omitempty"`
}

type Evidence struct {
	Scope
	Version   int    `json:"v"`
	Kind      string `json:"kind"`
	EventKey  string `json:"eventKey"`
	JobID     string `json:"jobId"`
	StepID    string `json:"stepId"`
	Attempt   int    `json:"attempt"`
	LaunchID  string `json:"launchId"`
	Provider  string `json:"provider"`
	InstallID string `json:"installId"`
	SessionID string `json:"sessionId,omitempty"`
	Request
}

// Request uses RequestID for Claude or both TurnID and ResponseID for Codex.
// Incomplete or mixed identities do not produce request evidence.
type Request struct {
	RequestID  string `json:"requestId,omitempty"`
	TurnID     string `json:"turnId,omitempty"`
	ResponseID string `json:"responseId,omitempty"`
	// EventUUID optionally correlates an exact Codex response with FancyTab.
	EventUUID string `json:"eventUuid,omitempty"`
}

var eventUUID = regexp.MustCompile(`^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$`)
var wireID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,255}$`)
var refID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

func validID(s string) bool { return wireID.MatchString(s) && !strings.Contains(s, "://") }

func deliveryHost(s string) string {
	const prefix = "sc-host-sha256-"
	if validID(s) && !strings.HasPrefix(s, prefix) {
		return s
	}
	return fmt.Sprintf("%s%x", prefix, sha256.Sum256([]byte(s)))
}

func key(parts ...string) string {
	encoded, _ := json.Marshal(parts)
	return fmt.Sprintf("%x", sha256.Sum256(encoded))
}

func (r Request) complete(provider string) bool {
	switch provider {
	case claude:
		return validID(r.RequestID) && r.TurnID == "" && r.ResponseID == "" && r.EventUUID == ""
	case codex:
		return validID(r.TurnID) && validID(r.ResponseID) && r.RequestID == "" && (r.EventUUID == "" || eventUUID.MatchString(r.EventUUID))
	}
	return false
}

func evidence(launch Evidence, result Result) []Evidence {
	rows := []Evidence{launch}
	if !validID(result.SessionID) {
		return rows
	}
	seen := make(map[string]bool)
	for _, request := range result.Requests {
		if !request.complete(launch.Provider) {
			continue
		}
		id := key("request", launch.TenantID, launch.IntegrationID, launch.InstallID, launch.Provider, request.RequestID, request.ResponseID)
		if seen[id] {
			continue
		}
		seen[id] = true
		claim := launch
		claim.Kind, claim.EventKey, claim.SessionID, claim.Request = "request", id, result.SessionID, request
		rows = append(rows, claim)
	}
	return rows
}
