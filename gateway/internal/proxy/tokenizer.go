package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"
)

// 分词服务必须使用与推理节点相同的模型和聊天模板。禁止跟随重定向转发消息。
var tokenizerClient = &http.Client{
	Timeout:       3 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func countPrompt(ctx context.Context, endpoint string, body []byte) (int, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return 0, err
	}
	// 保留模板输入，排除生成参数和业务扩展字段。
	payload := make(map[string]json.RawMessage)
	for _, key := range []string{"model", "messages", "tools", "chat_template", "chat_template_kwargs", "add_generation_prompt", "continue_final_message", "add_special_tokens", "mm_processor_kwargs"} {
		if v, ok := fields[key]; ok {
			payload[key] = v
		}
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return 0, errors.New("invalid tokenizer endpoint")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := tokenizerClient.Do(req)
	if err != nil {
		return 0, errors.New("tokenizer request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("tokenizer status %d", resp.StatusCode)
	}
	raw, err := readResponse(resp.Body, maxResponseBytes)
	if err != nil {
		return 0, errors.New("cannot read tokenizer response")
	}
	var result struct {
		Count int64 `json:"count"`
	}
	if json.Unmarshal(raw, &result) != nil || result.Count <= 0 || result.Count > math.MaxInt32 {
		return 0, errors.New("invalid tokenizer count")
	}
	return int(result.Count), nil
}
