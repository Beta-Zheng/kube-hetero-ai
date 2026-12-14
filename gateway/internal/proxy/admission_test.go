package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/gin-gonic/gin"
)

// 首选失败期间第二个候选被摘流，第三个候选仍能使用剩余的一次转发机会。
func TestSkipStaleFallback(t *testing.T) {
	up := newFakeUpstream(t, nil)
	_, fm, fl, reg := newTestProxy(t, up)
	// 使用独立的 Agent 地址，让测试也经过真实的健康与模型过滤。
	for _, id := range []string{"node-b", "node-c"} {
		other := newFakeUpstream(t, nil)
		reg.Register(config.BackendEndpoint{NodeID: id, URL: other.srv.URL})
		reg.PollNode(context.Background(), id)
	}
	h := NewHandler(config.Config{DefaultRoutingPolicy: "round-robin", RoutingTrace: true}, reg, router.NewScorer(), fm, fl)
	var calls []string
	h.client.Transport = responseTransport(func(req *http.Request) (*http.Response, error) {
		calls = append(calls, req.URL.Host)
		if len(calls) == 1 {
			reg.MarkUnhealthy("node-b", 1, "offline")
			return &http.Response{StatusCode: 502, Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(sseContent("ok") + sseUsage(16, 1) + "data: [DONE]\n\n"))}, nil
	})
	r := gin.New()
	r.POST("/v1/chat/completions", h.ChatCompletions)
	w := doChat(t, r, chatBody)
	if w.Code != 200 || w.Header().Get("X-Selected-Node") != "node-c" || len(calls) != 2 || len(fm.reserved) != 1 || len(fm.settles) != 1 || fm.settles[0].actual != 17 || len(fl.recs) != 1 {
		t.Fatalf("status=%d headers=%v attempts=%v settlements=%v", w.Code, w.Header(), calls, fm.settles)
	}
	for _, b := range reg.Snapshot() {
		if b.LocalInflight != 0 || b.Healthy != (b.Endpoint.NodeID == "node-c") {
			t.Fatal(b)
		}
	}
}

func TestDelayedFailureAfterReplacement(t *testing.T) {
	up := newFakeUpstream(t, nil)
	_, fm, fl, reg := newTestProxy(t, up)
	replacement := newFakeUpstream(t, nil)
	h := NewHandler(config.Config{}, reg, router.NewScorer(), fm, fl)
	started, release := make(chan struct{}), make(chan struct{})
	h.client.Transport = responseTransport(func(*http.Request) (*http.Response, error) {
		close(started)
		<-release
		return nil, io.ErrUnexpectedEOF
	})
	r := gin.New()
	r.POST("/v1/chat/completions", h.ChatCompletions)
	result := make(chan int, 1)
	go func() { result <- doChat(t, r, chatBody).Code }()
	select {
	case <-started:
	case status := <-result:
		t.Fatalf("request ended early: %d", status)
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("no upstream request")
	}
	reg.Register(config.BackendEndpoint{NodeID: up.nodeID, URL: replacement.srv.URL})
	reg.PollNode(context.Background(), up.nodeID)
	close(release)
	if status := <-result; status != 502 || len(fm.settles) != 1 || fm.settles[0].actual != 0 {
		t.Fatal(status, fm.settles)
	}
	if b := reg.Snapshot()[0]; !b.Healthy || b.CircuitOpen || b.LocalInflight != 0 || b.EndpointGeneration != 2 {
		t.Fatal(b)
	}
}

func TestOutputLimitMatchesReservation(t *testing.T) {
	for _, tc := range []struct {
		field string
		want  int
	}{
		{"", 256}, {`,"max_completion_tokens":17`, 17}, {`,"max_tokens":9`, 9},
		{`,"max_tokens":0`, 0}, {`,"max_completion_tokens":-1`, 0}, {`,"max_tokens":2,"max_completion_tokens":3`, 0},
	} {
		t.Run(tc.field, func(t *testing.T) {
			up := newFakeUpstream(t, nil)
			_, fm, fl, reg := newTestProxy(t, up)
			h := NewHandler(config.Config{}, reg, router.NewScorer(), fm, fl)
			h.client.Transport = responseTransport(func(req *http.Request) (*http.Response, error) {
				var fields map[string]json.RawMessage
				if err := json.NewDecoder(req.Body).Decode(&fields); err != nil {
					t.Fatal(err)
				}
				var n int
				if err := json.Unmarshal(fields["max_tokens"], &n); err != nil || n != tc.want || fields["max_completion_tokens"] != nil || string(fields["seed"]) != "9007199254740993" {
					t.Fatal(fields, err)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("data: [DONE]\n\n"))}, nil
			})
			r := gin.New()
			r.POST("/v1/chat/completions", h.ChatCompletions)
			body := strings.Replace(chatBody, `,"max_tokens":8`, `,"seed":9007199254740993`+tc.field, 1)
			w := doChat(t, r, body)
			if tc.want == 0 {
				if w.Code != 400 || len(fm.reserved) != 0 {
					t.Fatal(w.Code, fm.reserved)
				}
			} else if w.Code != 200 || len(fm.reserved) != 1 || fm.reserved[0] != int64(testEstPrompt+tc.want) {
				t.Fatal(w.Code, fm.reserved)
			}
		})
	}
}

func TestReserveMultipleChoices(t *testing.T) {
	up := newFakeUpstream(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "data: [DONE]\n\n") })
	r, fm, _, _ := newTestProxy(t, up)
	w := doChat(t, r, strings.Replace(chatBody, `"max_tokens":8`, `"max_tokens":8,"n":3`, 1))
	if w.Code != 200 || len(fm.reserved) != 1 || fm.reserved[0] != testEstPrompt+24 {
		t.Fatal(w.Code, fm.reserved)
	}
}
