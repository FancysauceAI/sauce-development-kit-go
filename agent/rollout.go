package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	sdk "github.com/FancysauceAI/sauce-development-kit-go"
)

// A resumed thread cannot opt into raw response events. Pin the existing
// file and the end of history before turn/start. Never scan old messages.
type rollout struct {
	file      *os.File
	offset    int64
	turn      string
	responses *codexResponses
	completed bool
}

const maxRolloutAppend = 8 << 20

func openRollout(ctx context.Context, home, thread, path string) *rollout {
	root, err := os.OpenRoot(home)
	if err != nil {
		return nil
	}
	defer root.Close()
	if path == "" {
		// Older servers can omit the path. Only accept a unique match.
		err = fs.WalkDir(root.FS(), "sessions", func(name string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if d.Type().IsRegular() && strings.HasPrefix(d.Name(), "rollout-") && strings.HasSuffix(d.Name(), "-"+thread+".jsonl") {
				if path != "" {
					return os.ErrInvalid
				}
				path = filepath.FromSlash(name)
			}
			return nil
		})
	} else if filepath.IsAbs(path) {
		relative, relErr := filepath.Rel(home, path)
		// The server can return the physical spelling of a linked home.
		if relErr != nil || !filepath.IsLocal(relative) {
			physical, e := filepath.EvalSymlinks(home)
			if e != nil {
				return nil
			}
			relative, relErr = filepath.Rel(physical, path)
		}
		path, err = relative, relErr
	}
	if err != nil || !filepath.IsLocal(path) {
		return nil
	}
	info, err := root.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	file, err := root.Open(path)
	if err != nil {
		return nil
	}
	current, err := file.Stat()
	if err != nil || !current.Mode().IsRegular() || !os.SameFile(info, current) {
		file.Close()
		return nil
	}
	return &rollout{file: file, offset: current.Size()}
}

type rolloutRecord struct {
	Type    string
	Payload struct {
		Thread      string `json:"thread_id"`
		Turn        string `json:"turn_id"`
		Response    string `json:"response_id"`
		Usage       json.RawMessage
		ThreadUsage json.RawMessage `json:"thread_token_usage"`
	}
}

type rolloutCounters struct {
	Input  *int64 `json:"input_tokens"`
	Output *int64 `json:"output_tokens"`
	Read   *int64 `json:"cached_input_tokens"`
	Write  *int64 `json:"cache_write_input_tokens"`
	Total  int64  `json:"total_tokens"`
}

func (c rolloutCounters) agrees(total tokenUsage) bool {
	return c.Total == total.TotalTokens && (c.Input == nil || *c.Input == total.InputTokens) &&
		(c.Output == nil || *c.Output == total.OutputTokens) && (c.Read == nil || *c.Read == total.CachedInputTokens) &&
		(c.Write == nil || *c.Write == total.CacheWriteInputTokens)
}

func (r *rollout) requests(thread string) []sdk.Request {
	info, err := r.file.Stat()
	if err != nil || r.turn == "" || info.Size() <= r.offset || info.Size()-r.offset > maxRolloutAppend {
		return nil
	}
	scan := bufio.NewScanner(io.NewSectionReader(r.file, r.offset, info.Size()-r.offset))
	scan.Buffer(nil, maxRolloutAppend+1)
	responses := r.responses
	seen := make(map[string]bool)
	for scan.Scan() {
		var record rolloutRecord
		if json.Unmarshal(scan.Bytes(), &record) != nil || record.Type != "token_usage_record" {
			continue
		}
		p := record.Payload
		if p.Thread != thread || p.Turn != r.turn {
			continue
		}
		if p.Response == "" || seen[p.Response] {
			responses.invalid = true
			continue
		}
		seen[p.Response] = true
		n := len(responses.native)
		responses.native = append(responses.native, sdk.Request{TurnID: r.turn, ResponseID: p.Response})
		// Decode counts separately. A malformed count disqualifies the
		// UUID, but the request still has a native response identity.
		var u, total rolloutCounters
		if n >= len(responses.checkpoints) || json.Unmarshal(p.Usage, &u) != nil ||
			json.Unmarshal(p.ThreadUsage, &total) != nil || !total.agrees(responses.checkpoints[n].total) ||
			u.Input == nil || u.Output == nil || u.Read == nil {
			responses.invalid = true
			continue
		}
		usage := tokenUsage{InputTokens: *u.Input, OutputTokens: *u.Output, CachedInputTokens: *u.Read, TotalTokens: u.Total}
		if u.Write != nil {
			usage.CacheWriteInputTokens = *u.Write
		}
		responses.usage = append(responses.usage, usage)
	}
	if scan.Err() != nil {
		return nil
	}
	return responses.requests(thread, r.completed)
}
