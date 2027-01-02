package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type frame struct {
	ID     json.RawMessage
	Method string
	Error  json.RawMessage
	Result *codexReply
	Params struct {
		ThreadID, TurnID, ResponseID string
		Run                          hook
		Turn, Usage, TokenUsage      json.RawMessage
		Item                         codexItem
		ToModel                      string
		RateLimits                   struct{ Primary, Secondary *rateWindow }
	}
}

type codexItem struct{ Type, Text, Phase string }
type rateWindow struct {
	UsedPercent int
	ResetsAt    int64
}
type server struct {
	rollout *rollout
	schema  *jsonschema.Schema
	tier    string
	proof   sessionProof
	native  json.RawMessage
	retryAt time.Time
	stream
	sequence   int
	early      []frame
	buffered   int
	sandbox    string
	turnPolicy string
}

func (s *server) request(method string, params any) (*codexReply, error) {
	s.sequence++
	if err := s.send(map[string]any{"id": s.sequence, "method": method, "params": params}); err != nil {
		return nil, err
	}

	for {
		var f frame
		size, err := s.next(&f)
		if err != nil {
			return nil, err
		}
		if f.ID == nil {
			if method == "turn/start" || f.Method == "hook/completed" {
				s.buffered += size
				if s.buffered > maxFrame || len(s.early) >= 128 {
					return nil, errors.New("agent: excessive early Codex notifications")
				}
				s.early = append(s.early, f)
			}
			continue
		}
		if string(f.ID) == strconv.Itoa(s.sequence) && method == "hooks/list" && f.Error != nil {
			return &codexReply{}, nil
		}
		if string(f.ID) == strconv.Itoa(s.sequence) && f.Error != nil {
			s.native = slices.Clone(s.lines.Bytes())
			var e struct {
				Code    int
				Message string
			}
			if json.Unmarshal(f.Error, &e) == nil {
				kind := Other
				if method == "thread/resume" && e.Code == -32600 && strings.HasPrefix(e.Message, "no rollout found for thread id ") {
					kind = SessionNotFound
				}
				return nil, &TurnError{Kind: kind, Message: e.Message}
			}
		}
		if string(f.ID) != strconv.Itoa(s.sequence) || f.Method != "" || f.Error != nil || f.Result == nil {
			return nil, fmt.Errorf("agent: Codex rejected %s", method)
		}
		return f.Result, nil
	}
}

// Server requests may arrive while awaiting an RPC reply or during a turn.
func (s *server) next(f *frame) (int, error) {
	for {
		*f = frame{}
		raw, err := s.read(f)
		if err == nil && f.Method == "account/rateLimits/updated" {
			s.retryAt = time.Time{}
			for _, window := range []*rateWindow{f.Params.RateLimits.Primary, f.Params.RateLimits.Secondary} {
				if window != nil && window.UsedPercent >= 100 && window.ResetsAt > 0 && window.ResetsAt > s.retryAt.Unix() {
					s.retryAt = time.Unix(window.ResetsAt, 0).UTC()
				}
			}
		}
		if err != nil || f.ID == nil || f.Method == "" {
			return len(raw), err
		}
		reply := map[string]any{"id": f.ID}
		switch f.Method {
		case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
			reply["result"] = map[string]string{"decision": "decline"}
		case "item/permissions/requestApproval":
			reply["result"] = map[string]any{"permissions": struct{}{}, "scope": "turn"}
		case "item/tool/requestUserInput":
			reply["result"] = map[string]any{"answers": struct{}{}}
		case "mcpServer/elicitation/request":
			reply["result"] = map[string]string{"action": "decline"}
		case "execCommandApproval", "applyPatchApproval":
			reply["result"] = map[string]any{"decision": map[string]any{"denied": map[string]string{"rejection": "No user is available"}}}
		case "item/tool/call":
			reply["result"] = map[string]any{"success": false, "contentItems": []any{}}
		default:
			reply["error"] = map[string]any{"code": -32601, "message": "Unsupported request"}
		}
		if err := s.send(reply); err != nil {
			return 0, err
		}
	}
}
