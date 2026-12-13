package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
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
}

func (r upstreamResult) clientClosed() upstreamResult {
	r.disconnected = true
	r.status = statusClientClosedRequest
	return r
}

type tokenUsage struct {
	Prompt     int `json:"prompt_tokens"`
	Completion int `json:"completion_tokens"`
}

// 仅在尚未读取推理结果时切换节点，最多尝试两个候选。
func (h *Handler) openUpstream(ctx context.Context, candidates []router.BackendState, body []byte) (*http.Response, router.BackendState, int) {
	var chosen router.BackendState
	status := http.StatusBadGateway
	for _, candidate := range candidates[:min(2, len(candidates))] {
		chosen = candidate
		if ctx.Err() != nil {
			return nil, chosen, statusClientClosedRequest
		}
		ep := chosen.Endpoint
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.URL+"/v1/chat/completions", bytes.NewReader(body))
		if err != nil {
			log.Printf("build chat request node=%q: %v", ep.NodeID, err)
			status = http.StatusBadGateway
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := h.client.Do(req)
		if err == nil && resp.StatusCode < http.StatusBadGateway {
			return resp, chosen, resp.StatusCode
		}
		if err == nil {
			resp.Body.Close()
			err = fmt.Errorf("upstream status %d", resp.StatusCode)
		}
		status = h.upstreamFailure(ctx, ep.NodeID, err)
		if status == statusClientClosedRequest {
			break
		}
		if resp != nil && resp.StatusCode == http.StatusGatewayTimeout {
			status = http.StatusGatewayTimeout
		}
	}
	return nil, chosen, status
}

func (h *Handler) upstreamFailure(ctx context.Context, node string, err error) int {
	if ctx.Err() != nil {
		return statusClientClosedRequest
	}
	h.registry.MarkUnhealthy(node, err.Error())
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
		if data.Usage != nil {
			result.prompt, result.completion = data.Usage.Prompt, data.Usage.Completion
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
	return result, nil
}

type streamChunk struct {
	Choices []struct {
		Delta struct {
			Content          string            `json:"content"`
			Reasoning        string            `json:"reasoning"`
			ReasoningContent string            `json:"reasoning_content"`
			ToolCalls        []json.RawMessage `json:"tool_calls"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *tokenUsage     `json:"usage"`
	Error json.RawMessage `json:"error"`
}

func (chunk streamChunk) hasDelta() bool {
	if len(chunk.Choices) == 0 {
		return false
	}
	d := chunk.Choices[0].Delta
	return d.Content != "" || d.Reasoning != "" || d.ReasoningContent != "" || len(d.ToolCalls) > 0
}

// 只转发以空行结束的完整事件。首个事件写出后，HTTP 状态码无法再修改。
func forwardStream(c *gin.Context, body io.Reader, node, model string, estimate int, start time.Time) (upstreamResult, error) {
	result := upstreamResult{status: http.StatusOK}
	var usage *tokenUsage
	var event, payload strings.Builder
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
			if usage != nil {
				result.prompt, result.completion = usage.Prompt, usage.Completion
			} else {
				result.prompt = estimate
			}
			return result, nil
		}
		if chunk.Usage != nil {
			usage = chunk.Usage
		}
		// 断连时按已写出的非空增量估算，一个增量可能包含多个 Token。
		if chunk.hasDelta() {
			if result.completion == 0 {
				result.ttft = elapsedMs(start)
				ttftHist.WithLabelValues(model, node).Observe(result.ttft / 1000)
			}
			result.prompt = estimate
			result.completion++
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
