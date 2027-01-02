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
	Events []Event `json:"events"`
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
	Role         string    `json:"role,omitempty"`
	StartedAt    time.Time `json:"startedAt,omitzero"`
	EndedAt      time.Time `json:"endedAt,omitzero"`
	SessionID    string    `json:"sessionId,omitempty"`
	Links        []Link    `json:"links,omitempty"`
}

type Link struct {
	Kind          string `json:"kind"`
	IntegrationID string `json:"integrationId,omitempty"`
	Host          string `json:"host,omitempty"`
	ExecutionID   string `json:"executionId,omitempty"`
}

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

// UnmarshalJSON upgrades session links in older batches and open steps.
func (o *Observation) UnmarshalJSON(data []byte) error {
	type observation Observation
	var stored struct {
		observation
		Links []struct {
			Link
			ID string
		} `json:"links"`
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return err
	}
	*o = Observation(stored.observation)
	for _, l := range stored.Links {
		if l.Kind == "original_session" {
			if o.SessionID == "" && validID(l.ID) {
				o.SessionID = l.ID
			}
		} else {
			o.Links = append(o.Links, l.Link)
		}
	}
	return nil
}
