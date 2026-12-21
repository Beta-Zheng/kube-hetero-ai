package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/charm/kube-hetero-ai/gateway/internal/timing"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/gin-gonic/gin"
)

const (
	maxResponseBytes = 32 << 20
	maxErrorBytes    = 1 << 20
	maxEventBytes    = 4 << 20
)

var errResponseTooLarge = errors.New("upstream response exceeds size limit")

type upstreamResult struct {
	status             int
	prompt, completion int
	ttft               float64
	disconnected       bool
	reported           *tokenUsage
	source             string
}

// 仅应用成功写出且完成刷新的用量，避免计入断连时写失败的事件。
func (r *upstreamResult) applyReportedUsage() {
	if r.reported != nil && !r.disconnected {
		r.prompt, r.completion = *r.reported.Prompt, *r.reported.Completion
		r.source = "upstream_reported"
	}
}

func (r upstreamResult) clientClosed() upstreamResult {
	r.disconnected = true
	r.status = statusClientClosedRequest
	return r
}

type tokenUsage struct {
	Prompt     *int `json:"prompt_tokens"`
	Completion *int `json:"completion_tokens"`
}

// 缺字段与明确上报零用量的含义不同。账单的 Token 列为 PostgreSQL INTEGER。
func (u *tokenUsage) valid() bool {
	if u == nil || u.Prompt == nil || u.Completion == nil {
		return false
	}
	p, c := *u.Prompt, *u.Completion
	return p >= 0 && c >= 0 && p <= math.MaxInt32 && c <= math.MaxInt32-p
}

type attemptTrace struct {
	Node       string `json:"node"`
	Generation uint64 `json:"endpoint_generation"`
	Status     int    `json:"status"`
}

// 首选由 SelectAndAcquire 占用。返回响应体时由调用方释放，失败尝试在这里释放。
// 仅 502/503/504 和传输错误触发切换，普通应用错误按原状态交付。
func (h *Handler) openUpstream(ctx context.Context, candidates []router.BackendState, model string, body []byte, stream bool, attempts *[]attemptTrace) (*http.Response, router.BackendState, int) {
	var chosen router.BackendState
	status := http.StatusBadGateway
	for i, candidate := range candidates {
		if len(*attempts) >= 2 {
			break
		}
		if i == 0 {
			chosen = candidate
		} else {
			fallback, ok := h.registry.AcquireFallback(candidate, model)
			if !ok {
				continue
			}
			chosen = fallback
		}
		if ctx.Err() != nil {
			h.registry.Release(chosen, false)
			return nil, chosen, statusClientClosedRequest
		}
		ep := chosen.Endpoint
		payload := body
		if stream {
			payload = injectStreamIncludeUsage(body, ep.ContinuousUsage)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.URL+"/v1/chat/completions", bytes.NewReader(payload))
		if err != nil {
			log.Printf("build chat request node=%q: %v", ep.NodeID, err)
			status = http.StatusBadGateway
			h.registry.Release(chosen, false)
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		if !h.registry.CanForward(chosen, model) {
			h.registry.Release(chosen, false)
			if len(*attempts) == 0 {
				status = http.StatusServiceUnavailable
			}
			continue
		}
		attemptStart := time.Now()
		resp, err := h.client.Do(req)
		timing.UpstreamHeaders.Since(attemptStart)
		attempt := attemptTrace{Node: ep.NodeID, Generation: chosen.EndpointGeneration}
		if resp != nil {
			attempt.Status = resp.StatusCode
		}
		*attempts = append(*attempts, attempt)
		if err == nil && resp.StatusCode != 502 && resp.StatusCode != 503 && resp.StatusCode != 504 {
			return resp, chosen, resp.StatusCode
		}
		if err == nil {
			resp.Body.Close()
			err = fmt.Errorf("upstream status %d", resp.StatusCode)
		}
		status = h.upstreamFailure(ctx, chosen, err)
		h.registry.Release(chosen, false)
		if status == statusClientClosedRequest {
			break
		}
		if resp != nil && resp.StatusCode == http.StatusGatewayTimeout {
			status = http.StatusGatewayTimeout
		}
	}
	return nil, chosen, status
}

func (h *Handler) upstreamFailure(ctx context.Context, chosen router.BackendState, err error) int {
	if ctx.Err() != nil {
		return statusClientClosedRequest
	}
	h.registry.MarkUnhealthy(chosen.Endpoint.NodeID, chosen.EndpointGeneration, err.Error())
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return http.StatusGatewayTimeout
	}
	return http.StatusBadGateway
}

// 额外读取一个字节，避免把截断的 JSON 当作完整响应。
func readResponse(body io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errResponseTooLarge
	}
	return data, nil
}

func forwardResponse(c *gin.Context, resp *http.Response, node, model string, estimate int, stream bool, start time.Time) (upstreamResult, error) {
	if stream && resp.StatusCode == http.StatusOK {
		return forwardStream(c, resp.Body, node, model, estimate, start)
	}
	limit := int64(maxResponseBytes)
	if stream {
		limit = maxErrorBytes
	}
	if resp.ContentLength > limit {
		return upstreamResult{}, errResponseTooLarge
	}
	body, err := readResponse(resp.Body, limit)
	if err != nil {
		return upstreamResult{}, err
	}
	result := upstreamResult{status: resp.StatusCode, ttft: elapsedMs(start)}
	if resp.StatusCode == http.StatusOK {
		var data struct {
			Usage *tokenUsage `json:"usage"`
		}
		if err := json.Unmarshal(body, &data); err != nil {
			return upstreamResult{}, fmt.Errorf("invalid JSON response: %w", err)
		}
		result.prompt = estimate
		result.source = "estimated_prompt"
		if data.Usage.valid() {
			result.reported = data.Usage
		}
	}
	if c.Request.Context().Err() != nil {
		return upstreamResult{}.clientClosed(), nil
	}
	c.Header("Content-Type", "application/json")
	c.Status(resp.StatusCode)
	if n, err := c.Writer.Write(body); err != nil || n != len(body) {
		return upstreamResult{}.clientClosed(), nil
	}
	result.applyReportedUsage()
	return result, nil
}

type streamChunk struct {
	Choices []struct {
		TokenIDs []int64 `json:"token_ids"`
		Delta    struct {
			Content          string            `json:"content"`
			Reasoning        string            `json:"reasoning"`
			ReasoningContent string            `json:"reasoning_content"`
			ToolCalls        []json.RawMessage `json:"tool_calls"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *tokenUsage     `json:"usage"`
	Error json.RawMessage `json:"error"`
}

type deltaSummary struct {
	tokens             int
	estimated          bool
	count              int
	reasoning, content bool
}

// 同一候选的一次增量可能有多个字段。没有 usage 时只估算一次。
func (chunk streamChunk) summarize() deltaSummary {
	var summary deltaSummary
	for _, choice := range chunk.Choices {
		d := choice.Delta
		reasoning := d.Reasoning != "" || d.ReasoningContent != ""
		content := d.Content != ""
		summary.reasoning = summary.reasoning || reasoning
		summary.content = summary.content || content
		visible := reasoning || content || hasToolOutput(d.ToolCalls)
		if visible {
			summary.count++
		}
		// 部分引擎发送不含正文的特殊 Token。token_ids 是本次增量，usage 是累计值。
		if len(choice.TokenIDs) > 0 {
			summary.tokens += len(choice.TokenIDs)
		} else if visible {
			summary.tokens++
			summary.estimated = true
		}
	}
	return summary
}

func hasToolOutput(calls []json.RawMessage) bool {
	for _, raw := range calls {
		var call struct {
			Function struct {
				Name      string
				Arguments json.RawMessage
			}
		}
		if json.Unmarshal(raw, &call) != nil {
			continue
		}
		args := string(call.Function.Arguments)
		if call.Function.Name != "" || (args != "" && args != "null" && args != `""`) {
			return true
		}
	}
	return false
}

// 只转发以空行结束的完整事件。首个事件写出后，HTTP 状态码无法再修改。
func forwardStream(c *gin.Context, body io.Reader, node, model string, estimate int, start time.Time) (upstreamResult, error) {
	result := upstreamResult{status: http.StatusOK}

	var event, payload strings.Builder
	var deltas int
	var hasOutput bool
	var seenReasoning, seenContent bool
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 64<<10), maxEventBytes+1)
	for scanner.Scan() {
		if c.Request.Context().Err() != nil {
			return result.clientClosed(), nil
		}
		line := scanner.Text()
		if event.Len()+len(line)+1 > maxEventBytes {
			return result, errResponseTooLarge
		}
		event.WriteString(line)
		event.WriteByte('\n')
		if value, ok := strings.CutPrefix(line, "data:"); ok {
			payload.WriteString(strings.TrimPrefix(value, " "))
			payload.WriteByte('\n')
		}
		if line != "" {
			continue
		}
		data := strings.TrimSpace(payload.String())
		done := data == "[DONE]"
		var chunk streamChunk
		if data != "" && !done {
			if err := json.Unmarshal([]byte(data), &chunk); err != nil {
				return result, fmt.Errorf("invalid SSE data: %w", err)
			}
			if len(chunk.Error) > 0 && string(chunk.Error) != "null" {
				return result, errors.New("upstream SSE error")
			}
		}
		if !c.Writer.Written() {
			c.Header("Content-Type", "text/event-stream")
			c.Header("Cache-Control", "no-cache")
		}
		if n, err := c.Writer.WriteString(event.String()); err != nil || n != event.Len() {
			return result.clientClosed(), nil
		}
		if err := flushEvent(c.Writer); err != nil {
			return result.clientClosed(), nil
		}
		event.Reset()
		payload.Reset()
		if done {
			if result.source == "" {
				result.prompt = estimate
				result.source = "estimated_stream"
			}
			return result, nil
		}
		// 统计值只覆盖已刷新成功的事件。后续增量缺少累计值时，仅估算新增部分。
		summary := chunk.summarize()
		n := summary.count
		var ms float64
		if (n > 0 && deltas == 0) || (summary.reasoning && !seenReasoning) || (summary.content && !seenContent) {
			ms = elapsedMs(start)
			if summary.reasoning && !seenReasoning {
				firstDeltaHist.WithLabelValues(model, node, "reasoning").Observe(ms / 1000)
				seenReasoning = true
			}
			if summary.content && !seenContent {
				firstDeltaHist.WithLabelValues(model, node, "content").Observe(ms / 1000)
				seenContent = true
			}
		}
		if n > 0 && deltas == 0 {
			result.ttft = ms
			ttftHist.WithLabelValues(model, node).Observe(ms / 1000)
		}
		deltas += n
		if summary.tokens > 0 {
			if !hasOutput {
				result.prompt = estimate
				result.completion = 0
				result.source = "stream_token_ids"
			}
			if summary.estimated {
				if !hasOutput || result.source == "estimated_stream" {
					result.source = "estimated_stream"
				} else {
					result.source = "mixed_stream"
				}
			} else if result.source == "upstream_reported" || result.source == "estimated_stream" {
				result.source = "mixed_stream"
			}
			result.completion += summary.tokens
			hasOutput = true
		}
		if chunk.Usage.valid() {
			result.reported = chunk.Usage
			result.applyReportedUsage()
		}
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return result, errResponseTooLarge
		}
		return result, fmt.Errorf("read SSE: %w", err)
	}
	return result, errors.New("SSE ended before [DONE]")
}

// Gin 的 Flush 不返回错误。底层支持 FlushError 时直接读取写入结果。
func flushEvent(w gin.ResponseWriter) error {
	if wrapped, ok := w.(interface{ Unwrap() http.ResponseWriter }); ok {
		if f, ok := wrapped.Unwrap().(interface{ FlushError() error }); ok {
			return f.FlushError()
		}
	}
	w.Flush()
	return nil
}

func readChatRequest(c *gin.Context, limit int64) ([]byte, error) {
	if c.Request.ContentLength > limit {
		return nil, &http.MaxBytesError{Limit: limit}
	}
	return io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, limit))
}
