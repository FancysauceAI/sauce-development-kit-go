package agent

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

type tokenUsage struct {
	InputTokens, OutputTokens, CachedInputTokens, TotalTokens, CacheWriteInputTokens int64
}

func usageOf(raw json.RawMessage) (tokenUsage, bool) {
	u, ok := reportedUsage(raw)
	// Without output there is no completed request to correlate.
	return u, ok && u.OutputTokens > 0
}

func reportedUsage(raw json.RawMessage) (tokenUsage, bool) {
	// A missing cached count cannot safely be interpreted as a cache miss.
	u := tokenUsage{InputTokens: -1, OutputTokens: -1, CachedInputTokens: -1}
	const maxExact = 1<<53 - 1
	ok := json.Unmarshal(raw, &u) == nil && u.InputTokens >= 0 && u.OutputTokens >= 0 && u.CachedInputTokens >= 0 &&
		u.CacheWriteInputTokens >= 0 && u.CacheWriteInputTokens <= u.InputTokens-u.CachedInputTokens && u.TotalTokens > 0 && u.TotalTokens <= maxExact &&
		u.InputTokens == u.TotalTokens-u.OutputTokens
	return u, ok
}

type checkpoint struct {
	last, total tokenUsage
}

type codexResponses struct {
	native      []fs.Request
	usage       []tokenUsage
	checkpoints []checkpoint
	invalid     bool
	resumed     bool
}

func (r *codexResponses) add(turn, id string, raw json.RawMessage) {
	if id == "" {
		r.invalid = true
		return
	}
	u, ok := usageOf(raw)
	r.invalid = r.invalid || !ok
	r.native = append(r.native, fs.Request{TurnID: turn, ResponseID: id})
	r.usage = append(r.usage, u)
}

func (r *codexResponses) checkpoint(raw json.RawMessage) {
	var update struct{ Last, Total json.RawMessage }
	if json.Unmarshal(raw, &update) != nil {
		r.invalid = true
		return
	}
	last, ok := usageOf(update.Last)
	total, valid := usageOf(update.Total)
	if !ok || !valid {
		r.invalid = true
		return
	}
	var prev tokenUsage
	if n := len(r.checkpoints); n > 0 {
		prev = r.checkpoints[n-1].total
	}
	// On resume, the first total includes the thread history. Its last
	// request must still agree with raw usage. Later deltas must be exact.
	if r.resumed && len(r.checkpoints) == 0 {
		if total.InputTokens < last.InputTokens || total.OutputTokens < last.OutputTokens || total.CachedInputTokens < last.CachedInputTokens || total.CacheWriteInputTokens < last.CacheWriteInputTokens {
			r.invalid = true
		}
		r.checkpoints = append(r.checkpoints, checkpoint{last, total})
		return
	}
	delta := tokenUsage{
		CacheWriteInputTokens: total.CacheWriteInputTokens - prev.CacheWriteInputTokens,
		InputTokens:           total.InputTokens - prev.InputTokens,
		OutputTokens:          total.OutputTokens - prev.OutputTokens,
		CachedInputTokens:     total.CachedInputTokens - prev.CachedInputTokens,
		TotalTokens:           total.TotalTokens - prev.TotalTokens,
	}
	if delta != last {
		r.invalid = true
	}
	r.checkpoints = append(r.checkpoints, checkpoint{last, total})
}

// The app server reports request IDs and thread counters separately. Only
// attach FancyTab identities when both streams agree for the entire turn.
func (r *codexResponses) requests(thread string, completed bool) []fs.Request {
	if !completed || r.invalid || len(r.native) != len(r.checkpoints) {
		return r.native
	}
	seen := make(map[string]bool)
	requests := slices.Clone(r.native)
	for i, request := range requests {
		u := r.usage[i]
		if seen[request.ResponseID] || u != r.checkpoints[i].last {
			return r.native
		}
		seen[request.ResponseID] = true
		key := fmt.Sprintf("codex|%s|%d|%d|%d|%d", thread, r.checkpoints[i].total.TotalTokens, u.InputTokens, u.OutputTokens, u.CachedInputTokens)
		digest := sha256.Sum256([]byte(key))
		requests[i].EventUUID = fmt.Sprintf("%x-%x-%x-%x-%x", digest[:4], digest[4:6], digest[6:8], digest[8:10], digest[10:16])
	}
	return requests
}

// Counts are independent of collector discovery. A cumulative total can
// include old turns, so add each distinct update's last request only.
type turnCounts struct {
	lastTotal         int64
	updates, rawUsage map[string]Usage
	ids               map[string]bool
}

func addUsage(counts map[string]Usage, model string, t tokenUsage) map[string]Usage {
	if counts == nil {
		counts = make(map[string]Usage)
	}
	u := counts[model]
	u.InputTokens += t.InputTokens - t.CachedInputTokens - t.CacheWriteInputTokens
	u.OutputTokens += t.OutputTokens
	u.CacheReadTokens += t.CachedInputTokens
	u.CacheWriteTokens += t.CacheWriteInputTokens
	counts[model] = u
	return counts
}

func (c *turnCounts) update(model string, raw json.RawMessage) {
	var update struct {
		Last  json.RawMessage
		Total tokenUsage
	}
	if json.Unmarshal(raw, &update) != nil || update.Total.TotalTokens <= c.lastTotal {
		return
	}
	if u, ok := reportedUsage(update.Last); ok {
		c.lastTotal = update.Total.TotalTokens
		c.updates = addUsage(c.updates, model, u)
	}
}

func (c *turnCounts) raw(model, id string, raw json.RawMessage) {
	if id == "" || c.ids[id] {
		return
	}
	if u, ok := reportedUsage(raw); ok {
		if c.ids == nil {
			c.ids = make(map[string]bool)
		}
		c.ids[id] = true
		c.rawUsage = addUsage(c.rawUsage, model, u)
	}
}

func (c *turnCounts) usage() map[string]Usage {
	if c.updates != nil {
		return c.updates
	}
	return c.rawUsage
}
