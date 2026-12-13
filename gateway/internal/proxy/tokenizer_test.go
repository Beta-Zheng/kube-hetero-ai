package proxy

import (
	"context"
	"encoding/json"
	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/gin-gonic/gin"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTokenizedPromptReservation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var fields map[string]any
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil {
			t.Error(err)
		}
		if fields["model"] != testModel || fields["messages"] == nil || fields["stream"] != nil || fields["max_tokens"] != nil || r.Header.Get("Authorization") != "" {
			t.Error("wrong tokenizer fields")
		}
		_, _ = io.WriteString(w, `{"count":4200}`)
	}))
	defer server.Close()
	t.Setenv("TOKENIZER_URLS", `{"`+testModel+`":"`+server.URL+`"}`)
	up := newFakeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		sseHeader(w)
		_, _ = io.WriteString(w, sseContent("one"))
	})
	_, fm, fl, reg := newTestProxy(t, up)
	h := NewHandler(config.Load(), reg, router.NewScorer(), fm, fl)
	r := gin.New()
	r.POST("/v1/chat/completions", h.ChatCompletions)
	doChat(t, r, chatBody)
	rec := fl.waitRecords(t, 1)[0]
	if len(fm.reserved) != 1 || fm.reserved[0] != 4208 || rec.PromptTokens != 4200 || rec.CompletionTokens != 1 || rec.UsageSource != "tokenized_prompt_estimated_stream" {
		t.Fatal(fm.reserved, rec)
	}
}
func TestInvalidTokenization(t *testing.T) {
	for _, raw := range []string{`{}`, `{"count":0}`, `{"count":-2}`, `{"count":2147483648}`, `{"count":0.5}`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, raw) }))
		_, err := countPrompt(context.Background(), srv.URL, []byte(chatBody))
		srv.Close()
		if err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
