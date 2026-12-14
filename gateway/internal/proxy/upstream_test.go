package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestPayloadBoundaries(t *testing.T) {
	const limit = 128
	for _, size := range []int{limit - 1, limit, limit + 1} {
		body := chatBody + strings.Repeat(" ", size-len(chatBody))
		for _, length := range []int64{-1, int64(size)} {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
			c.Request.ContentLength = length
			got, err := readChatRequest(c, limit)
			var over *http.MaxBytesError
			if size > limit {
				if !errors.As(err, &over) {
					t.Fatalf("size=%d content length=%d err=%v", size, length, err)
				}
			} else if err != nil || string(got) != body {
				t.Fatalf("size=%d request err=%v", size, err)
			}
		}
		got, err := readResponse(strings.NewReader(body), limit)
		if size > limit {
			if !errors.Is(err, errResponseTooLarge) || got != nil {
				t.Fatalf("partial response: %q, err=%v", got, err)
			}
		} else if err != nil || string(got) != body {
			t.Fatalf("size=%d response err=%v", size, err)
		}
	}
}

func TestRequestTooLargeBeforeReserve(t *testing.T) {
	fm, fl := &fakeMeter{}, &fakeLedger{}
	h := &Handler{meter: fm, ledger: fl}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(chatBody))
	c.Request.ContentLength = maxRequestBytes + 1
	c.Request.Header.Set("Authorization", "Bearer "+testAPIKey)
	h.ChatCompletions(c)
	if w.Code != 413 || len(fm.reserved) != 0 || len(fm.settles) != 0 || len(fl.recs) != 0 {
		t.Fatalf("http=%d reservations=%v", w.Code, fm.reserved)
	}
}

func TestInvalidEndpointFallback(t *testing.T) {
	up := newFakeUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	_, fm, fl, reg := newTestProxy(t, up)
	h := NewHandler(config.Config{}, reg, router.NewScorer(), fm, fl)
	good := reg.Snapshot()[0]
	bad := good
	bad.Endpoint.URL = "http://[invalid"
	if _, err := reg.SelectAndAcquire(h.scorer, router.RouteRequest{Model: testModel}); err != nil {
		t.Fatal(err)
	}
	var attempts []attemptTrace
	resp, chosen, status := h.openUpstream(context.Background(), []router.BackendState{bad, good}, testModel, []byte(chatBody), true, &attempts)
	if resp == nil {
		t.Fatalf("fallback failed: %d", status)
	}
	resp.Body.Close()
	reg.Release(chosen, false)
	if chosen.Endpoint.URL != good.Endpoint.URL || !reg.Snapshot()[0].Healthy {
		t.Fatal("bad candidate affected fallback")
	}
	reg.Register(bad.Endpoint)
	r := gin.New()
	r.POST("/v1/chat/completions", h.ChatCompletions)
	w := doChat(t, r, chatBody)
	if w.Code != 503 || len(fm.settles) != 1 || fm.settles[0].actual != 0 || len(fl.recs) != 1 {
		t.Fatalf("http=%d settlements=%v", w.Code, fm.settles)
	}
}

type responseTransport func(*http.Request) (*http.Response, error)

func (f responseTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestUpstreamReadFailure(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		stream               bool
		prefix               string
		failure              error
		wire, status, tokens int
	}{
		{"timeout before event", true, "", context.DeadlineExceeded, 504, 504, 0},
		{"timeout after event", true, sseContent("first"), context.DeadlineExceeded, 200, 504, 1},
		{"broken stream", true, sseContent("first"), io.ErrUnexpectedEOF, 200, 502, 1},
		{"broken JSON", false, "{", io.ErrUnexpectedEOF, 502, 502, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstream(t, nil)
			_, fm, fl, reg := newTestProxy(t, up)
			h := NewHandler(config.Config{}, reg, router.NewScorer(), fm, fl)
			calls := 0
			h.client.Transport = responseTransport(func(*http.Request) (*http.Response, error) {
				calls++
				return &http.Response{StatusCode: 200, Body: io.NopCloser(io.MultiReader(strings.NewReader(tc.prefix), iotest.ErrReader(tc.failure)))}, nil
			})
			r := gin.New()
			r.POST("/v1/chat/completions", h.ChatCompletions)
			body := chatBody
			if !tc.stream {
				body = strings.Replace(body, "true", "false", 1)
			}
			w := doChat(t, r, body)
			if calls != 1 || len(fm.settles) != 1 || len(fl.recs) != 1 {
				t.Fatalf("calls=%d settlements=%v records=%v", calls, fm.settles, fl.recs)
			}
			rec := fl.recs[0]
			if w.Code != tc.wire || rec.StatusCode != tc.status || rec.Disconnected || rec.CompletionTokens != tc.tokens || reg.Snapshot()[0].Healthy {
				t.Fatalf("http=%d record=%+v", w.Code, rec)
			}
			if tc.wire == 200 && w.Body.String() != tc.prefix {
				t.Fatalf("unexpected stream suffix: %q", w.Body.String())
			}
		})
	}
}

type failingWriter struct{ *httptest.ResponseRecorder }

func (w failingWriter) WriteString(s string) (int, error) {
	if w.Body.Len() != 0 {
		return 0, io.ErrClosedPipe
	}
	return w.ResponseRecorder.WriteString(s)
}

func TestWriteFailureExcludesFailedEvent(t *testing.T) {
	c, _ := gin.CreateTestContext(failingWriter{httptest.NewRecorder()})
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	body := sseContent("a") + sseContent("b") + "data: [DONE]\n\n"
	got, err := forwardStream(c, strings.NewReader(body), "n", testModel, 16, time.Now())
	if err != nil || got.status != 499 || got.completion != 1 {
		t.Fatalf("result=%+v err=%v", got, err)
	}
}

func TestResponseLimitAndUpstreamStatus(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stream   bool
		upstream int
		length   int64
		expected int
	}{
		{"oversized completion", false, 200, maxResponseBytes + 1, 502},
		{"oversized stream error", true, 400, maxErrorBytes + 1, 502},
		{"upstream 499", true, 499, 2, 499},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstream(t, nil)
			_, fm, fl, reg := newTestProxy(t, up)
			h := NewHandler(config.Config{}, reg, router.NewScorer(), fm, fl)
			h.client.Transport = responseTransport(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.upstream, ContentLength: tc.length, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})
			r := gin.New()
			r.POST("/v1/chat/completions", h.ChatCompletions)
			body := chatBody
			if !tc.stream {
				body = strings.Replace(body, "true", "false", 1)
			}
			w := doChat(t, r, body)
			if w.Code != tc.expected || len(fm.settles) != 1 || fm.settles[0].actual != 0 || len(fl.recs) != 1 || fl.recs[0].Disconnected || fl.recs[0].StatusCode != tc.expected || !reg.Snapshot()[0].Healthy {
				t.Fatalf("http=%d records=%+v settlements=%+v", w.Code, fl.recs, fm.settles)
			}
		})
	}
}

type flushFailure struct{ *httptest.ResponseRecorder }

func (flushFailure) FlushError() error { return io.ErrClosedPipe }

func TestFlushErrorStopsStreamBeforeCounting(t *testing.T) {
	c, _ := gin.CreateTestContext(flushFailure{httptest.NewRecorder()})
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	got, err := forwardStream(c, strings.NewReader(sseContent("first")), "n", testModel, 16, time.Now())
	if err != nil || !got.disconnected || got.status != 499 || got.completion != 0 {
		t.Fatalf("result=%+v err=%v", got, err)
	}
}

func TestStreamStopsAtDone(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	body := io.MultiReader(strings.NewReader(sseContent("first")+sseUsage(9, 4)+"data: [DONE]\n\n"), iotest.ErrReader(context.DeadlineExceeded))
	got, err := forwardStream(c, body, "n", testModel, 16, time.Now())
	if err != nil || got.status != 200 || got.prompt != 9 || got.completion != 4 {
		t.Fatalf("result=%+v err=%v", got, err)
	}
}

func TestDisconnectUsesFlushedUsage(t *testing.T) {
	first := `data: {"choices":[{"delta":{"content":"several tokens"}}],"usage":{"prompt_tokens":20,"completion_tokens":7}}` + "\n\n"
	c, _ := gin.CreateTestContext(failingWriter{httptest.NewRecorder()})
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	got, err := forwardStream(c, strings.NewReader(first+sseUsage(20, 12)), "n", testModel, 16, time.Now())
	if err != nil || got.status != 499 || got.prompt != 20 || got.completion != 7 || got.source != "upstream_reported" || *got.reported.Completion != 7 {
		t.Fatal(got, err)
	}
}
func TestContinuousUsageAndFallback(t *testing.T) {
	if !strings.Contains(string(injectStreamIncludeUsage([]byte(chatBody), true)), "continuous_usage_stats") {
		t.Fatal("missing usage option")
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	body := sseContent("first") + sseUsage(20, 7) + `data: {"choices":[{"delta":{"content":"a"}},{"delta":{"reasoning":"b"}}]}` + "\n\ndata: [DONE]\n\n"
	got, err := forwardStream(c, strings.NewReader(body), "n", testModel, 16, time.Now())
	if err != nil || got.source != "mixed_stream" || got.completion != 9 || got.prompt != 20 {
		t.Fatal(got, err)
	}
}

func TestFirstDeltaByKind(t *testing.T) {
	node := t.Name()
	empty := `data: {"choices":[{"delta":{"tool_calls":[{"function":{"arguments":""}}]}}]}` + "\n\n"
	reasoning := `data: {"choices":[{"delta":{"reasoning_content":"step"}}]}` + "\n\n"
	both := `data: {"choices":[{"delta":{"reasoning":"step","content":"a","tool_calls":[{"function":{"name":"call"}}]}}]}` + "\n\n"
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	got, err := forwardStream(c, strings.NewReader(empty+reasoning+both+both+"data: [DONE]\n\n"), node, testModel, 16, time.Now())
	if err != nil || got.completion != 3 {
		t.Fatal(got, err)
	}
	for _, kind := range []string{"reasoning", "content"} {
		metric := firstDeltaHist.WithLabelValues(testModel, node, kind)
		var sample dto.Metric
		if err := metric.(prometheus.Metric).Write(&sample); err != nil || sample.GetHistogram().GetSampleCount() != 1 {
			t.Fatal(kind, err)
		}
		firstDeltaHist.DeleteLabelValues(testModel, node, kind)
	}
}

func TestTokenIDsRespectFlushAndCumulativeUsage(t *testing.T) {
	ids := `data: {"choices":[{"token_ids":[11,12],"delta":{"content":"two tokens"}}]}` + "\n\n"
	special := `data: {"choices":[{"token_ids":[7],"delta":{"role":"assistant"}}]}` + "\n\n"
	for _, tc := range []struct {
		body   string
		tokens int
		source string
	}{
		{special + ids, 3, "stream_token_ids"},
		{ids + sseContent("x"), 3, "mixed_stream"},
		{ids + sseUsage(12, 6), 6, "upstream_reported"},
	} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
		got, err := forwardStream(c, strings.NewReader(tc.body+"data: [DONE]\n\n"), "n", testModel, 16, time.Now())
		if err != nil || got.completion != tc.tokens || got.source != tc.source {
			t.Fatal(got, err)
		}
	}
	c, _ := gin.CreateTestContext(failingWriter{httptest.NewRecorder()})
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	got, err := forwardStream(c, strings.NewReader(ids+ids), "n", testModel, 16, time.Now())
	if err != nil || got.status != 499 || got.completion != 2 {
		t.Fatal(got, err)
	}
}
