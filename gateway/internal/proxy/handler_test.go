package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/charm/kube-hetero-ai/gateway/internal/meter"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/gin-gonic/gin"
)

func init() {
	gin.SetMode(gin.TestMode)
}

const (
	testAPIKey      = "test-key"
	testTenant      = "t-1"
	testModel       = "Qwen3.5-9B"
	chatBody        = `{"model":"` + testModel + `","stream":true,"max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`
	testEstPrompt   = 16 // estimatePromptAndPrefix("hi") => max(16, 3/2+12)
	testMetricsText = "hetero_gpu_util_ratio 0.1\n" +
		"hetero_gpu_mem_used_bytes 1000000000\n" +
		"hetero_gpu_mem_total_bytes 68719476736\n" +
		"hetero_node_rtt_ms 30\n"
)

type settleCall struct {
	tenant string
	req    string
	actual int64
}

type fakeMeter struct {
	mu       sync.Mutex
	reserved []int64
	settles  []settleCall
}

func (f *fakeMeter) Reserve(_ context.Context, _, _ string, tokens int64) (meter.ReserveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reserved = append(f.reserved, tokens)
	return meter.ReserveResult{Allowed: true}, nil
}

func (f *fakeMeter) SettleWithUsage(_ context.Context, tenant, req string, actual int64, _ *meter.UsageRecord) (meter.SettleResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settles = append(f.settles, settleCall{tenant: tenant, req: req, actual: actual})
	return meter.SettleResult{Settled: true}, nil
}

// waitSettles blocks until n settle calls have been recorded or the deadline passes.
func (f *fakeMeter) waitSettles(t *testing.T, n int) []settleCall {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		out := append([]settleCall(nil), f.settles...)
		f.mu.Unlock()
		if len(out) >= n {
			return out
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	t.Fatalf("timed out waiting for %d settle calls, have %+v", n, f.settles)
	return nil
}

type fakeLedger struct {
	mu   sync.Mutex
	recs []meter.UsageRecord
}

func (f *fakeLedger) LookupTenant(_ context.Context, apiKey string) (meter.TenantQuota, bool, error) {
	if apiKey != testAPIKey {
		return meter.TenantQuota{}, false, nil
	}
	return meter.TenantQuota{TenantID: testTenant, APIKey: apiKey}, true, nil
}

func (f *fakeLedger) UpsertTenantQuota(_ context.Context, _ meter.TenantQuota) error { return nil }

func (f *fakeLedger) Enqueue(rec meter.UsageRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recs = append(f.recs, rec)
	return nil
}
func (f *fakeLedger) ComputeCostUSD(string, int, int) float64 { return 0 }

func (f *fakeLedger) waitRecords(t *testing.T, n int) []meter.UsageRecord {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		out := append([]meter.UsageRecord(nil), f.recs...)
		f.mu.Unlock()
		if len(out) >= n {
			return out
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	t.Fatalf("timed out waiting for %d usage records, have %+v", n, f.recs)
	return nil
}

// fakeUpstream is a vLLM-compatible node agent serving /health, /metrics and /v1/chat/completions.
type fakeUpstream struct {
	srv    *httptest.Server
	chat   http.HandlerFunc
	nodeID string
	// release is closed at cleanup so handlers that park waiting for the gateway to
	// hang up never keep httptest.Server.Close() blocked.
	release chan struct{}
}

func newFakeUpstream(t *testing.T, chat http.HandlerFunc) *fakeUpstream {
	t.Helper()
	up := &fakeUpstream{chat: chat, nodeID: "node-a", release: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"status":"ok","node_id":%q,"serving_mode":"online","gpu_model":"MetaX-C500-64G","vendor":"metax","served_models":[%q]}`, up.nodeID, testModel)
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, testMetricsText)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		// Drain the body so net/http starts its background read and propagates a
		// gateway-side disconnect as r.Context().Done().
		_, _ = io.Copy(io.Discard, r.Body)
		up.chat(w, r)
	})
	up.srv = httptest.NewServer(mux)
	t.Cleanup(func() {
		close(up.release)
		up.srv.Close()
	})
	return up
}

// holdUntilGatewayHangsUp blocks until the gateway drops its upstream request or the test ends.
func (up *fakeUpstream) holdUntilGatewayHangsUp(r *http.Request) {
	select {
	case <-r.Context().Done():
	case <-up.release:
	}
}

func newTestProxy(t *testing.T, up *fakeUpstream) (*gin.Engine, *fakeMeter, *fakeLedger, *router.DiscoveryRegistry) {
	t.Helper()
	reg := router.NewDiscoveryRegistry([]config.BackendEndpoint{{
		NodeID:   up.nodeID,
		URL:      up.srv.URL,
		Vendor:   "metax",
		GPUModel: "MetaX-C500-64G",
	}}, time.Hour)
	reg.PollAll(context.Background())

	fm := &fakeMeter{}
	fl := &fakeLedger{}
	h := NewHandler(config.Config{DefaultRoutingPolicy: "auto"}, reg, router.NewScorer(), fm, fl)

	r := gin.New()
	r.POST("/v1/chat/completions", h.ChatCompletions)
	return r, fm, fl, reg
}

func sseContent(content string) string {
	return "data: " + fmt.Sprintf(`{"choices":[{"delta":{"content":%q}}]}`, content) + "\n\n"
}

func sseUsage(prompt, completion int) string {
	return "data: " + fmt.Sprintf(`{"choices":[],"usage":{"prompt_tokens":%d,"completion_tokens":%d}}`, prompt, completion) + "\n\n"
}

func doChat(t *testing.T, r *gin.Engine, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func sseHeader(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
}

func TestStreamCleanCompletionSettlesWithAuthoritativeUsage(t *testing.T) {
	up := newFakeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		sseHeader(w)
		for _, c := range []string{"a", "b", "c"} {
			_, _ = io.WriteString(w, sseContent(c))
		}
		_, _ = io.WriteString(w, sseUsage(20, 7))
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	})
	r, fm, fl, _ := newTestProxy(t, up)

	rec := doChat(t, r, chatBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Selected-Node"); got != "node-a" {
		t.Fatalf("X-Selected-Node = %q", got)
	}
	if !strings.Contains(rec.Body.String(), "data: [DONE]") {
		t.Fatalf("stream did not pass through [DONE]: %q", rec.Body.String())
	}

	settles := fm.waitSettles(t, 1)
	// Trailing usage chunk is authoritative: 20 prompt + 7 completion, not the 3 deltas or the estimate.
	if settles[0].actual != 27 || settles[0].tenant != testTenant {
		t.Fatalf("settle = %+v, want tenant=%s actual=27", settles[0], testTenant)
	}
	recs := fl.waitRecords(t, 1)
	if rec := recs[0]; rec.Disconnected || rec.StatusCode != 200 || rec.PromptTokens != 20 || rec.CompletionTokens != 7 {
		t.Fatalf("usage record = %+v", rec)
	}
	if n := len(fm.reserved); n != 1 || fm.reserved[0] != int64(testEstPrompt+8) {
		t.Fatalf("reserved = %v, want [%d]", fm.reserved, testEstPrompt+8)
	}
}

func TestStreamClientDisconnectSettlesByStreamedChunks(t *testing.T) {
	released := make(chan struct{})
	var up *fakeUpstream
	up = newFakeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		sseHeader(w)
		fl, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, sseContent("a"))
		fl.Flush()
		_, _ = io.WriteString(w, sseContent("b"))
		fl.Flush()
		// Hold the stream open until the gateway drops its upstream request.
		up.holdUntilGatewayHangsUp(r)
		close(released)
	})
	r, fm, fl, _ := newTestProxy(t, up)

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(chatBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("client request: %v", err)
	}
	defer resp.Body.Close()

	// Read until two content deltas have been received, then hang up like an impatient client.
	dataLines := 0
	br := bufio.NewReader(resp.Body)
	for dataLines < 2 {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("reading stream after %d data lines: %v", dataLines, err)
		}
		if strings.HasPrefix(line, "data:") {
			dataLines++
		}
	}
	cancel()
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatalf("upstream request was not canceled after client hang-up")
	}

	settles := fm.waitSettles(t, 1)
	// No usage chunk arrived, so billing falls back to estimated prompt + streamed deltas actually pushed.
	if settles[0].actual != int64(testEstPrompt+2) {
		t.Fatalf("settle actual = %d, want %d (estimate %d + 2 streamed chunks)", settles[0].actual, testEstPrompt+2, testEstPrompt)
	}
	recs := fl.waitRecords(t, 1)
	if !recs[0].Disconnected || recs[0].StatusCode != statusClientClosedRequest || recs[0].CompletionTokens != 2 {
		t.Fatalf("usage record = %+v, want disconnected with 2 completion tokens", recs[0])
	}
}

func TestUnaryCompletionSettlesWithUpstreamUsage(t *testing.T) {
	up := newFakeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"cmpl-1","choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":20,"completion_tokens":7}}`)
	})
	r, fm, fl, _ := newTestProxy(t, up)

	body := `{"model":"` + testModel + `","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`
	rec := doChat(t, r, body)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"cmpl-1"`) {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	settles := fm.waitSettles(t, 1)
	if settles[0].actual != 27 {
		t.Fatalf("settle actual = %d, want 27", settles[0].actual)
	}
	recs := fl.waitRecords(t, 1)
	if recs[0].PromptTokens != 20 || recs[0].CompletionTokens != 7 || recs[0].Disconnected {
		t.Fatalf("usage record = %+v", recs[0])
	}
}

func TestUnaryUpstreamClientErrorRefundsReservation(t *testing.T) {
	up := newFakeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"message":"context length exceeded"}}`)
	})
	r, fm, fl, _ := newTestProxy(t, up)

	body := `{"model":"` + testModel + `","messages":[{"role":"user","content":"hi"}]}`
	rec := doChat(t, r, body)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "context length exceeded") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	settles := fm.waitSettles(t, 1)
	if settles[0].actual != 0 {
		t.Fatalf("failed upstream call must refund fully, settle actual = %d", settles[0].actual)
	}
	recs := fl.waitRecords(t, 1)
	if recs[0].StatusCode != http.StatusBadRequest || recs[0].TotalTokens != 0 {
		t.Fatalf("usage record = %+v", recs[0])
	}
}

func TestAllCandidatesFailReturns502AndTripsBreaker(t *testing.T) {
	up := newFakeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	r, fm, _, reg := newTestProxy(t, up)

	body := `{"model":"` + testModel + `","messages":[{"role":"user","content":"hi"}]}`
	rec := doChat(t, r, body)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body=%s", rec.Code, rec.Body.String())
	}
	settles := fm.waitSettles(t, 1)
	if settles[0].actual != 0 {
		t.Fatalf("all-candidates-failed must refund fully, settle actual = %d", settles[0].actual)
	}
	snap := reg.Snapshot()
	if len(snap) != 1 || snap[0].Healthy || !strings.Contains(snap[0].LastError, "upstream status 502") {
		t.Fatalf("backend should be marked unhealthy after 502, got %+v", snap)
	}
}

func TestClientHangUpBeforeUpstreamHeadersDoesNotTripBreaker(t *testing.T) {
	var up *fakeUpstream
	up = newFakeUpstream(t, func(_ http.ResponseWriter, r *http.Request) {
		// Upstream is slow to respond (e.g. cold prefill); never writes headers.
		up.holdUntilGatewayHangsUp(r)
	})
	r, fm, fl, reg := newTestProxy(t, up)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(chatBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	errCh := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		errCh <- err
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatalf("expected client request to fail after cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("client request did not return after cancellation")
	}

	settles := fm.waitSettles(t, 1)
	if settles[0].actual != 0 {
		t.Fatalf("client hang-up before generation must refund fully, settle actual = %d", settles[0].actual)
	}
	recs := fl.waitRecords(t, 1)
	if !recs[0].Disconnected || recs[0].StatusCode != statusClientClosedRequest {
		t.Fatalf("usage record = %+v, want disconnected with status 499", recs[0])
	}
	snap := reg.Snapshot()
	if len(snap) != 1 || !snap[0].Healthy {
		t.Fatalf("client hang-up must NOT mark the backend unhealthy, got %+v", snap)
	}
}

func TestEstimatePromptAndPrefixClampsToFloor(t *testing.T) {
	var parsed parsedChatRequest
	if err := json.Unmarshal([]byte(chatBody), &parsed); err != nil {
		t.Fatal(err)
	}
	est, prefix := estimatePromptAndPrefix(parsed, 0)
	if est != testEstPrompt {
		t.Fatalf("estimate = %d, want %d", est, testEstPrompt)
	}
	if prefix != "hi" {
		t.Fatalf("prefix source = %q", prefix)
	}
}

func TestInjectStreamIncludeUsagePreservesBody(t *testing.T) {
	out := injectStreamIncludeUsage([]byte(chatBody), false)
	if !bytes.Contains(out, []byte(`"include_usage":true`)) || !bytes.Contains(out, []byte(`"stream":true`)) {
		t.Fatalf("injected body = %s", out)
	}
	if got := injectStreamIncludeUsage([]byte("not json"), false); string(got) != "not json" {
		t.Fatalf("invalid JSON must pass through unchanged, got %q", got)
	}
}

func TestStreamDisconnectDuringReasoningAndToolCallsSettlesAllDeltas(t *testing.T) {
	released := make(chan struct{})
	var up *fakeUpstream
	up = newFakeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		sseHeader(w)
		fl, _ := w.(http.Flusher)
		// Role-only opening chunk must not be counted.
		_, _ = io.WriteString(w, "data: "+`{"choices":[{"delta":{"role":"assistant","content":""}}]}`+"\n\n")
		// vLLM (--reasoning-parser qwen4) emits delta.reasoning.
		_, _ = io.WriteString(w, "data: "+`{"choices":[{"delta":{"reasoning":"step1 "}}]}`+"\n\n")
		// llama-server emits delta.reasoning_content.
		_, _ = io.WriteString(w, "data: "+`{"choices":[{"delta":{"reasoning_content":"step2 "}}]}`+"\n\n")
		// Tool-call delta before any normal content arrives.
		_, _ = io.WriteString(w, "data: "+`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}}]}`+"\n\n")
		fl.Flush()
		up.holdUntilGatewayHangsUp(r)
		close(released)
	})
	r, fm, fl, _ := newTestProxy(t, up)

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(chatBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("client request: %v", err)
	}
	defer resp.Body.Close()

	dataLines := 0
	br := bufio.NewReader(resp.Body)
	for dataLines < 4 {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("reading stream after %d data lines: %v", dataLines, err)
		}
		if strings.HasPrefix(line, "data:") {
			dataLines++
		}
	}
	cancel()
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatalf("upstream request was not canceled after client hang-up")
	}

	settles := fm.waitSettles(t, 1)
	if settles[0].actual != int64(testEstPrompt+3) {
		t.Fatalf("settle actual = %d, want %d (estimate %d + 3 reasoning/tool deltas)", settles[0].actual, testEstPrompt+3, testEstPrompt)
	}
	recs := fl.waitRecords(t, 1)
	if !recs[0].Disconnected || recs[0].StatusCode != statusClientClosedRequest || recs[0].CompletionTokens != 3 || recs[0].TTFTMs <= 0 {
		t.Fatalf("usage record = %+v, want disconnected with 3 completion tokens and TTFTMs > 0", recs[0])
	}
}

func TestEstimatePromptAndPrefixCapsMultimodalBase64Image(t *testing.T) {
	bigB64 := strings.Repeat("A", 200000)
	mmBody := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,%s"}},{"type":"text","text":"Read chart"}]}]}`, testModel, bigB64)
	var parsed parsedChatRequest
	if err := json.Unmarshal([]byte(mmBody), &parsed); err != nil {
		t.Fatal(err)
	}
	est, prefix := estimatePromptAndPrefix(parsed, 0)
	// 1024 image budget + ~5 text tokens + 12 padding, instead of 100,000+ Base64 chars/2.
	if est < 1024 || est > 1100 {
		t.Fatalf("multimodal estimate = %d, want within [1024, 1100]", est)
	}
	if prefix != "" {
		t.Fatal("image request enabled text prefix affinity")
	}
}

type unreliableMeter struct {
	fakeMeter
	reserveErr error
	firstErr   error
	reason     string
	requestID  string
}

func (m *unreliableMeter) Reserve(_ context.Context, _, id string, _ int64) (meter.ReserveResult, error) {
	m.requestID = id
	return meter.ReserveResult{Allowed: m.reserveErr == nil}, m.reserveErr
}
func (m *unreliableMeter) SettleWithUsage(ctx context.Context, tenant, id string, actual int64, _ *meter.UsageRecord) (meter.SettleResult, error) {
	if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
		panic("settlement needs a live, bounded context")
	}
	m.settles = append(m.settles, settleCall{tenant, id, actual})
	if len(m.settles) == 1 && m.firstErr != nil {
		return meter.SettleResult{}, m.firstErr
	}
	return meter.SettleResult{Reason: m.reason, Charged: 9}, nil
}

func TestSettlementRetriesOnlyTransportFailures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		reason   string
		attempts int
	}{
		{"response lost", io.EOF, "ALREADY_SETTLED", 2},
		{"missing", nil, "RESERVATION_MISSING", 1},
		{"conflict", nil, "SETTLEMENT_CONFLICT", 1},
		{"permanent", fmt.Errorf("script error"), "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &unreliableMeter{firstErr: tc.err, reason: tc.reason}
			l := &fakeLedger{}
			h := &Handler{meter: m, ledger: l}
			h.settleAndLog(testTenant, "req", testModel, "node", "gpu", upstreamResult{prompt: 10, completion: 3, disconnected: true, status: 499}, 0)
			if len(m.settles) != tc.attempts || len(l.recs) != 1 {
				t.Fatalf("attempts=%v records=%v", m.settles, l.recs)
			}
			rec := l.recs[0]
			if tc.reason == "ALREADY_SETTLED" {
				if rec.SettlementState != "SETTLED" || rec.ChargedTokens == nil || *rec.ChargedTokens != 9 || rec.TotalTokens != 13 {
					t.Fatal(rec)
				}
			} else if rec.ChargedTokens != nil || rec.SettlementState == "" {
				t.Fatal(rec)
			}
			for _, call := range m.settles {
				if call != (settleCall{testTenant, "req", 13}) {
					t.Fatal(call)
				}
			}
		})
	}
}

func TestLostReservationResponseReleasesOnlyOwnID(t *testing.T) {
	m := &unreliableMeter{reserveErr: io.EOF, reason: "RESERVATION_MISSING"}
	h := &Handler{meter: m, ledger: &fakeLedger{}}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(chatBody))
	c.Request.Header.Set("Authorization", "Bearer "+testAPIKey)
	ctx, cancel := context.WithCancel(c.Request.Context())
	cancel()
	c.Request = c.Request.WithContext(ctx)
	h.ChatCompletions(c)
	if w.Code != 503 || m.requestID == "" || len(m.settles) != 1 || m.settles[0] != (settleCall{testTenant, m.requestID, 0}) {
		t.Fatalf("status=%d calls=%v", w.Code, m.settles)
	}
}

func TestStreamTermination(t *testing.T) {
	for _, tc := range []struct {
		name, body                  string
		wire, accounted, completion int
	}{
		{"empty", "", 502, 502, 0},
		{"invalid data", "data: {\n\n", 502, 502, 0},
		{"upstream error", sseContent("a") + "data: {\"error\":{}}\n\n", 200, 502, 1},
		{"usage before EOF", sseContent("first") + sseUsage(20, 7), 200, 502, 7},
		{"negative usage", sseContent("first") + sseUsage(20, -1), 200, 502, 1},
		{"partial usage", sseContent("first") + "data: {\"usage\":{}}\n\n", 200, 502, 1},
		{"stale usage", sseUsage(20, 7) + sseContent("next"), 200, 502, 1},
		{"missing done", sseContent("a"), 200, 502, 1},
		{"incomplete event", sseContent("a") + "data: [DONE]\n", 200, 502, 1},
		{"done", sseContent("a") + "data: [DONE]\n\n", 200, 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
				sseHeader(w)
				if _, err := io.WriteString(w, tc.body); err != nil {
					t.Errorf("write event: %v", err)
				}
			})
			r, fm, fl, reg := newTestProxy(t, up)
			w := doChat(t, r, chatBody)
			records := fl.waitRecords(t, 1)
			got := records[0]
			if w.Code != tc.wire || got.StatusCode != tc.accounted || got.Disconnected || got.CompletionTokens != tc.completion || len(records) != 1 || len(fm.waitSettles(t, 1)) != 1 {
				t.Fatalf("http=%d records=%+v", w.Code, records)
			}
			if tc.name == "usage before EOF" && (got.UsageSource != "upstream_reported" || got.PromptTokens != 20 || got.UpstreamCompletionTokens == nil || *got.UpstreamCompletionTokens != 7 || fm.waitSettles(t, 1)[0].actual != 27) {
				t.Fatal(got)
			}
			if tc.completion == 1 && got.UsageSource != "estimated_stream" {
				t.Fatal(got)
			}
			if reg.Snapshot()[0].Healthy != (tc.accounted == 200) {
				t.Fatal("wrong node health")
			}
			if tc.accounted != 200 && strings.Contains(w.Body.String(), "[DONE]") {
				t.Fatal("forwarded incomplete terminator")
			}
		})
	}
}

func TestImageEstimateAndAffinity(t *testing.T) {
	t.Setenv("IMAGE_TOKENS_PER_MODEL", `{"vision":512}`)
	cfg := config.Load()
	for _, tc := range []struct {
		kind string
		want int
	}{
		{"image_url", 1039}, {"unknown", 16},
	} {
		var req parsedChatRequest
		raw := fmt.Sprintf(`{"model":"vision","messages":[{"role":"system","content":"hello"},{"role":"user","content":[{"type":%q,"image_url":{"url":"https://example.org/a"}},{"type":%q,"image_url":{"url":"data:image/png;base64,AA=="}}]}]}`, tc.kind, tc.kind)
		if err := json.Unmarshal([]byte(raw), &req); err != nil {
			t.Fatal(err)
		}
		est, prefix := estimatePromptAndPrefix(req, cfg.ImageTokens[req.Model])
		if est != tc.want || prefix != "" {
			t.Fatal(tc.kind, est, prefix)
		}
	}
}

func TestRoutingHeadersUseActualUpstream(t *testing.T) {
	a := router.BackendState{Healthy: true, ServingMode: "online", Endpoint: config.BackendEndpoint{NodeID: "a"}, RTTMs: 3}
	b := a
	b.Endpoint.NodeID = "b"
	b.RTTMs = 40
	b.Waiting = 2
	for _, policy := range []string{"auto", "least-conn", "round-robin"} {
		decision, err := router.NewScorer().Select([]router.BackendState{a, b}, router.RouteRequest{Policy: policy})
		if err != nil {
			t.Fatal(err)
		}
		for _, trace := range []bool{false, true} {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			setRoutingHeaders(c, b, decision, trace)
			if w.Header().Get("X-Route-Score") != fmt.Sprintf("%.2f", decision.Scores[1].Total) {
				t.Fatal(w.Header())
			}
			raw := w.Header().Get("X-Route-Candidates")
			if trace {
				var scores []router.RouteScore
				if err := json.Unmarshal([]byte(raw), &scores); err != nil || len(scores) != 2 || scores[1].Node != "b" {
					t.Fatal(raw, err)
				}
			} else if raw != "" {
				t.Fatal("trace enabled by default")
			}
		}
	}
}
