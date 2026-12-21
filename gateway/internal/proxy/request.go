package proxy

import (
	"encoding/json"
	"errors"
	"github.com/charm/kube-hetero-ai/gateway/internal/timing"
	"github.com/gin-gonic/gin"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// 网关只解析路由和预扣所需的字段，转发时保留未知字段。
type parsedChatRequest struct {
	Model               string `json:"model"`
	Stream              bool   `json:"stream"`
	MaxTokens           *int   `json:"max_tokens"`
	MaxCompletionTokens *int   `json:"max_completion_tokens"`
	Choices             *int   `json:"n"`
	Messages            []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
}

// 代理和模拟引擎共用 max_tokens，保持预扣上限和转发上限一致。
func outputLimit(req parsedChatRequest, body []byte) (int, []byte, error) {
	if req.MaxTokens != nil && req.MaxCompletionTokens != nil {
		return 0, nil, errors.New("specify only one output limit")
	}
	limit := 256
	if req.MaxTokens != nil {
		limit = *req.MaxTokens
	} else if req.MaxCompletionTokens != nil {
		limit = *req.MaxCompletionTokens
	}
	if limit <= 0 {
		return 0, nil, errors.New("output limit must be positive")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return 0, nil, err
	}
	delete(fields, "max_completion_tokens")
	fields["max_tokens"] = json.RawMessage(strconv.Itoa(limit))
	out, err := json.Marshal(fields)
	return limit, out, err
}

// injectStreamIncludeUsage 在流式请求中设置 stream_options.include_usage=true，
// 上游支持该选项时，最后一个事件会包含用量统计。
// 无法修改请求体时仍转发原始请求。
func injectStreamIncludeUsage(rawBody []byte, continuous bool) []byte {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &m); err != nil {
		return rawBody
	}
	var opts map[string]json.RawMessage
	if raw := m["stream_options"]; len(raw) > 0 {
		if err := json.Unmarshal(raw, &opts); err != nil {
			return rawBody
		}
	}
	if opts == nil {
		opts = make(map[string]json.RawMessage)
	}
	opts["include_usage"] = json.RawMessage("true")
	if continuous {
		opts["continuous_usage_stats"] = json.RawMessage("true")
	}
	encoded, err := json.Marshal(opts)
	if err != nil {
		return rawBody
	}
	m["stream_options"] = encoded
	out, err := json.Marshal(m)
	if err != nil {
		return rawBody
	}
	return out
}

// 文本按每两个 Unicode 字符约一个 Token 估算。
// 前缀取首条消息或系统消息中的文本。
// 远程 URL 和 Base64 使用相同的模型配置，避免把图片编码计入文本。
func estimatePromptAndPrefix(parsed parsedChatRequest, perImage int32) (int, string) {
	if perImage <= 0 {
		perImage = 1024
	}
	textOnly := true
	var totalText strings.Builder
	var prefixSrc string
	imageTokens := 0
	for i, msg := range parsed.Messages {
		var s string
		switch v := msg.Content.(type) {
		case string:
			s = v
		case []any:
			var parts strings.Builder
			for _, item := range v {
				m, ok := item.(map[string]any)
				if !ok {
					textOnly = false
					continue
				}
				switch m["type"] {
				case "text":
					if t, ok := m["text"].(string); ok {
						parts.WriteString(t)
						parts.WriteByte(' ')
					}
				case "image_url":
					textOnly = false
					imageTokens += int(perImage)
				default:
					textOnly = false
				}
			}
			s = parts.String()
		default:
			textOnly = false
		}
		if i == 0 {
			prefixSrc = s
		}
		totalText.WriteString(s)
		totalText.WriteByte(' ')
	}
	est := utf8.RuneCountInString(totalText.String())/2 + imageTokens + 12
	if est < 16 {
		est = 16
	}
	// 非文本内容不参与文本前缀匹配，防止不同图片共用同一条路由记录。
	if !textOnly {
		return est, ""
	}
	return est, prefixSrc
}

type preparedChat struct {
	parsed        parsedChatRequest
	rawBody       []byte
	estPrompt     int
	prefixSrc     string
	tokenized     bool
	reserveTokens int64
}

// nil 表示已向客户端返回错误，尚未冻结配额。
func (h *Handler) prepareChat(c *gin.Context) *preparedChat {
	defer timing.Prepare.Since(time.Now())
	// 分块请求可能没有 Content-Length，必须在预扣前读到 EOF 或检测到超限。
	rawBody, err := readChatRequest(c, maxRequestBytes)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "chat request too large"})
			return nil
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
		return nil
	}
	var parsed parsedChatRequest
	if err := json.Unmarshal(rawBody, &parsed); err != nil || parsed.Model == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid chat completion JSON payload"})
		return nil
	}

	// 预扣量由输入估算值和输出上限组成。未指定输出上限时按 256 Token 预扣。
	maxOut, rawBody, err := outputLimit(parsed, rawBody)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return nil
	}
	estPrompt, prefixSrc := estimatePromptAndPrefix(parsed, h.cfg.ImageTokens[parsed.Model])
	tokenized := false
	if endpoint := h.cfg.TokenizerURLs[parsed.Model]; endpoint != "" {
		n, err := countPrompt(c.Request.Context(), endpoint, rawBody)
		if c.Request.Context().Err() != nil {
			c.Status(statusClientClosedRequest)
			return nil
		}
		if err != nil {
			log.Printf("prompt tokenization failed: %v", err)
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "prompt tokenization unavailable"})
			return nil
		}
		estPrompt = n
		tokenized = true
	}
	choices := 1
	if parsed.Choices != nil {
		choices = *parsed.Choices
	}
	if choices < 1 || estPrompt > math.MaxInt32 || maxOut > (math.MaxInt32-estPrompt)/choices {
		c.JSON(http.StatusBadRequest, gin.H{"error": "token estimate exceeds ledger range"})
		return nil
	}
	reserveTokens := int64(estPrompt + maxOut*choices)
	return &preparedChat{parsed: parsed, rawBody: rawBody, estPrompt: estPrompt, prefixSrc: prefixSrc, tokenized: tokenized, reserveTokens: reserveTokens}
}
