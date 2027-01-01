package fancysauce

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"
)

// BatchResultUsage holds billed token counts. InputTokens excludes cache reads
// and writes. A nil cache count means the provider did not report that metric.
type BatchResultUsage struct {
	InputTokens, OutputTokens                      int64
	CacheReadInputTokens, CacheCreationInputTokens *int64
}

// BatchResult describes one billed request in a provider batch. It contains no
// prompts or completions. BatchID and CustomID must remain stable across imports.
type BatchResult struct {
	Provider, BatchID, CustomID, Model string
	Usage                              BatchResultUsage
	ResponseID, FinishReason           string
	StartTime, EndTime                 time.Time
	Attribution, Metadata              Attribution
}

// RecordBatchResult records one provider batch result as a root client span.
// Use ForceFlush or Shutdown to wait for delivery.
func (c *Client) RecordBatchResult(ctx context.Context, r BatchResult) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if field := r.invalidField(); field != "" {
		return fmt.Errorf("fancysauce: invalid batch result field %s", field)
	}
	end := r.EndTime
	if end.IsZero() {
		end = time.Now()
	}
	start := r.StartTime
	if start.IsZero() || start.After(end) {
		start = end
	}

	ctx = c.Override(ctx, r.Attribution)
	ctx = c.Metadata(ctx, r.Metadata)
	attrs := c.attribution(ctx)
	attrs["gen_ai.operation.name"] = "chat"
	attrs["gen_ai.provider.name"] = r.Provider
	attrs["gen_ai.request.model"] = r.Model
	attrs["gen_ai.response.model"] = r.Model
	attrs["gen_ai.usage.input_tokens"] = r.Usage.InputTokens
	attrs["gen_ai.usage.output_tokens"] = r.Usage.OutputTokens
	attrs["fancysauce.batch.id"] = r.BatchID
	attrs["fancysauce.batch.custom_id"] = r.CustomID
	attrs["fancysauce.service_tier"] = "batch"
	if r.ResponseID != "" {
		attrs["gen_ai.response.id"] = r.ResponseID
	}
	if r.FinishReason != "" {
		attrs["gen_ai.response.finish_reasons"] = []string{r.FinishReason}
	}
	if v := r.Usage.CacheReadInputTokens; v != nil {
		attrs["gen_ai.usage.cache_read.input_tokens"] = *v
	}
	if v := r.Usage.CacheCreationInputTokens; v != nil {
		attrs["gen_ai.usage.cache_creation.input_tokens"] = *v
	}

	tid, sid := r.ids()
	return c.recordBatch(ctx, "chat "+r.Model, attrs, tid, sid, start, end)
}

func (r BatchResult) invalidField() string {
	switch {
	case strings.TrimSpace(r.Provider) == "":
		return "provider"
	case strings.TrimSpace(r.BatchID) == "":
		return "batchId"
	case strings.TrimSpace(r.CustomID) == "":
		return "customId"
	case strings.TrimSpace(r.Model) == "":
		return "model"
	case r.Usage.InputTokens < 0:
		return "usage.inputTokens"
	case r.Usage.OutputTokens < 0:
		return "usage.outputTokens"
	case r.Usage.CacheReadInputTokens != nil && *r.Usage.CacheReadInputTokens < 0:
		return "usage.cacheReadInputTokens"
	case r.Usage.CacheCreationInputTokens != nil && *r.Usage.CacheCreationInputTokens < 0:
		return "usage.cacheCreationInputTokens"
	}
	return ""
}

// Stable IDs match the TypeScript SDK, including its nonzero fallback.
func (r BatchResult) ids() ([16]byte, [8]byte) {
	trace := sha256.Sum256([]byte(strings.Join([]string{"fancysauce-batch-trace", r.Provider, r.BatchID}, "\x00")))
	span := sha256.Sum256([]byte(strings.Join([]string{"fancysauce-batch-span", r.Provider, r.BatchID, r.CustomID}, "\x00")))
	tid, sid := [16]byte(trace[:16]), [8]byte(span[:8])
	if tid == [16]byte{} {
		tid[15] = 1
	}
	if sid == [8]byte{} {
		sid[7] = 1
	}
	return tid, sid
}
