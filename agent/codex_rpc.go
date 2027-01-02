package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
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
		Item                         struct{ Type, Text string }
	}
}

type server struct {
	stream
	sequence int
	early    []frame
	buffered int
	sandbox  string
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
