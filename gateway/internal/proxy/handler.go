package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/charm/kube-hetero-ai/gateway/internal/meter"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	reqCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hetero_gateway_requests_total",
			Help: "Total inference requests processed by KubeHetero-AI gateway.",
		},
		[]string{"model", "node_id", "gpu_model", "status", "disconnected"},
	)
	ttftHist = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "hetero_gateway_ttft_seconds",
			Help:    "End-to-end TTFT observed at the gateway in seconds.",
			Buckets: []float64{0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"model", "node_id"},
	)
	tokensCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hetero_gateway_tokens_total",
			Help: "Total billed tokens processed by the gateway.",
		},
		[]string{"tenant_id", "node_id", "gpu_model", "type"},
	)
)

func init() {
	prometheus.MustRegister(reqCounter, ttftHist, tokensCounter)
}

// Handler wires HTTP endpoints for OpenAI inference, FinOps quota management, and admin APIs.
type Handler struct {
	cfg      config.Config
	registry *router.DiscoveryRegistry
	scorer   *router.Scorer
	meter    *meter.RedisMeter
	ledger   *meter.Ledger
	client   *http.Client
}

// NewHandler constructs a proxy Handler.
func NewHandler(cfg config.Config, reg *router.DiscoveryRegistry, sc *router.Scorer, rm *meter.RedisMeter, ld *meter.Ledger) *Handler {
	return &Handler{
		cfg:      cfg,
		registry: reg,
		scorer:   sc,
		meter:    rm,
		ledger:   ld,
		client:   &http.Client{Timeout: 120 * time.Second},
	}
}

type parsedChatRequest struct {
	Model     string `json:"model"`
	Stream    bool   `json:"stream"`
	MaxTokens int    `json:"max_tokens"`
	Messages  []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
}

// Healthz handles readiness and liveness probes.
func (h *Handler) Healthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok", "backends": len(h.registry.Snapshot())})
}

// ListModels aggregates served models across healthy backends.
func (h *Handler) ListModels(c *gin.Context) {
	seen := make(map[string]map[string]any)
	for _, b := range h.registry.Snapshot() {
		if !b.Healthy || b.SlotMode != "online" {
			continue
		}
		for _, m := range b.ServedModels {
			if _, ok := seen[m]; !ok {
				seen[m] = gin.H{"id": m, "object": "model", "owned_by": b.Endpoint.Vendor}
			}
		}
	}
	data := make([]map[string]any, 0, len(seen))
	for _, item := range seen {
		data = append(data, item)
	}
	c.JSON(http.StatusOK, gin.H{"object": "list", "data": data})
}

// AdminBackends exposes live backend state and telemetry.
func (h *Handler) AdminBackends(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"backends": h.registry.Snapshot()})
}

// AdminRegisterNode registers or updates a remote heterogeneous node agent endpoint.
func (h *Handler) AdminRegisterNode(c *gin.Context) {
	var ep config.BackendEndpoint
	if err := c.ShouldBindJSON(&ep); err != nil || ep.URL == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid backend endpoint payload"})
		return
	}
	h.registry.Register(ep)
	h.registry.PollAll(c.Request.Context())
	c.JSON(http.StatusOK, gin.H{"status": "registered", "node_id": ep.NodeID})
}

// AdminUpsertTenantQuota creates or resets a tenant's quota in PostgreSQL and Redis.
func (h *Handler) AdminUpsertTenantQuota(c *gin.Context) {
	tenantID := c.Param("tenant_id")
	var req struct {
		APIKey        string `json:"api_key"`
		RPMLimit      int    `json:"rpm_limit"`
		TPMLimit      int    `json:"tpm_limit"`
		BalanceTokens int64  `json:"balance_tokens"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || req.APIKey == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid tenant quota payload"})
		return
	}
	if req.RPMLimit <= 0 {
		req.RPMLimit = 600
	}
	if req.TPMLimit <= 0 {
		req.TPMLimit = 200000
	}
	q := meter.TenantQuota{
		TenantID:      tenantID,
		APIKey:        req.APIKey,
		RPMLimit:      req.RPMLimit,
		TPMLimit:      req.TPMLimit,
		BalanceTokens: req.BalanceTokens,
	}
	if err := h.ledger.UpsertTenantQuota(c.Request.Context(), q); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "updated", "tenant": q})
}

// ChatCompletions proxies OpenAI-compatible requests with quota enforcement and smart routing.
func (h *Handler) ChatCompletions(c *gin.Context) {
	apiKey := extractBearer(c.GetHeader("Authorization"))
	tenant, ok := h.ledger.LookupTenant(c.Request.Context(), apiKey)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid or missing API key"})
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(c.Request.Body, 10<<20))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
		return
	}
	var parsed parsedChatRequest
	if err := json.Unmarshal(rawBody, &parsed); err != nil || parsed.Model == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid chat completion JSON payload"})
		return
	}

	estPrompt, prefixSrc := estimatePromptAndPrefix(parsed)
	maxOut := parsed.MaxTokens
	if maxOut <= 0 {
		maxOut = 256
	}
	reserveTokens := int64(estPrompt + maxOut)
	reqID := "req-" + uuid.New().String()
	c.Header("X-Request-ID", reqID)

	resv, err := h.meter.Reserve(c.Request.Context(), tenant.TenantID, reqID, reserveTokens)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "quota reservation error: " + err.Error()})
		return
	}
	if !resv.Allowed {
		c.JSON(http.StatusTooManyRequests, gin.H{
			"error": gin.H{
				"code":    resv.Reason,
				"message": "request rejected by atomic quota limiter",
				"balance": resv.Balance,
				"frozen":  resv.Frozen,
			},
		})
		return
	}

	policy := c.GetHeader("X-Routing-Policy")
	if policy == "" {
		policy = h.cfg.DefaultRoutingPolicy
	}
	prefixKey := router.ComputePrefixKey(prefixSrc)
	decision, err := h.scorer.Select(h.registry.Snapshot(), router.RouteRequest{
		Model:        parsed.Model,
		PromptTokens: estPrompt,
		SLA:          c.GetHeader("X-SLA"),
		Policy:       policy,
		PrefixKey:    prefixKey,
	})
	if err != nil {
		h.settleAndLog(tenant.TenantID, reqID, parsed.Model, "none", "none", 0, 0, 0, 0, false, http.StatusServiceUnavailable)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		return
	}

	if parsed.Stream {
		h.handleStream(c, tenant, reqID, rawBody, parsed.Model, estPrompt, prefixKey, decision)
		return
	}
	h.handleUnary(c, tenant, reqID, rawBody, parsed.Model, estPrompt, prefixKey, decision)
}

func (h *Handler) handleUnary(
	c *gin.Context,
	tenant meter.TenantQuota,
	reqID string,
	rawBody []byte,
	model string,
	estPrompt int,
	prefixKey string,
	decision router.RouteDecision,
) {
	tStart := time.Now()
	maxAttempts := 2
	if len(decision.Candidates) < maxAttempts {
		maxAttempts = len(decision.Candidates)
	}

	var resp *http.Response
	var chosen router.BackendState
	var lastErr error

	for i := 0; i < maxAttempts; i++ {
		cand := decision.Candidates[i]
		upReq, _ := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, cand.Endpoint.URL+"/v1/chat/completions", bytes.NewReader(rawBody))
		upReq.Header.Set("Content-Type", "application/json")
		r, err := h.client.Do(upReq)
		if err != nil {
			lastErr = err
			h.registry.MarkUnhealthy(cand.Endpoint.NodeID, err.Error())
			continue
		}
		if r.StatusCode >= 502 {
			r.Body.Close()
			lastErr = fmt.Errorf("upstream status %d", r.StatusCode)
			h.registry.MarkUnhealthy(cand.Endpoint.NodeID, lastErr.Error())
			continue
		}
		resp = r
		chosen = cand
		break
	}

	if resp == nil {
		h.settleAndLog(tenant.TenantID, reqID, model, decision.Selected.Endpoint.NodeID, decision.Selected.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, http.StatusBadGateway)
		c.JSON(http.StatusBadGateway, gin.H{"error": fmt.Sprintf("all upstream candidates failed: %v", lastErr)})
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20))
	if err != nil {
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, http.StatusBadGateway)
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed reading upstream response"})
		return
	}

	promptTok, compTok := estPrompt, 0
	var parsedResp struct {
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if resp.StatusCode == http.StatusOK && json.Unmarshal(body, &parsedResp) == nil && parsedResp.Usage != nil {
		promptTok = parsedResp.Usage.PromptTokens
		compTok = parsedResp.Usage.CompletionTokens
	} else if resp.StatusCode >= 400 {
		promptTok, compTok = 0, 0
	}

	if resp.StatusCode == http.StatusOK {
		h.scorer.RecordPrefixAffinity(prefixKey, chosen.Endpoint.NodeID)
	}
	latMs := elapsedMs(tStart)
	h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, promptTok, compTok, latMs, latMs, false, resp.StatusCode)
	setRoutingHeaders(c, chosen, decision)
	c.Data(resp.StatusCode, "application/json", body)
}

func (h *Handler) handleStream(
	c *gin.Context,
	tenant meter.TenantQuota,
	reqID string,
	rawBody []byte,
	model string,
	estPrompt int,
	prefixKey string,
	decision router.RouteDecision,
) {
	tStart := time.Now()
	injectedBody := injectStreamIncludeUsage(rawBody)

	var resp *http.Response
	var chosen router.BackendState
	var lastErr error

	maxAttempts := 2
	if len(decision.Candidates) < maxAttempts {
		maxAttempts = len(decision.Candidates)
	}
	for i := 0; i < maxAttempts; i++ {
		cand := decision.Candidates[i]
		upReq, _ := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, cand.Endpoint.URL+"/v1/chat/completions", bytes.NewReader(injectedBody))
		upReq.Header.Set("Content-Type", "application/json")
		r, err := h.client.Do(upReq)
		if err != nil {
			lastErr = err
			h.registry.MarkUnhealthy(cand.Endpoint.NodeID, err.Error())
			continue
		}
		if r.StatusCode >= 502 {
			r.Body.Close()
			lastErr = fmt.Errorf("upstream status %d", r.StatusCode)
			h.registry.MarkUnhealthy(cand.Endpoint.NodeID, lastErr.Error())
			continue
		}
		resp = r
		chosen = cand
		break
	}

	if resp == nil {
		h.settleAndLog(tenant.TenantID, reqID, model, decision.Selected.Endpoint.NodeID, decision.Selected.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, http.StatusBadGateway)
		c.JSON(http.StatusBadGateway, gin.H{"error": fmt.Sprintf("all upstream candidates failed: %v", lastErr)})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, resp.StatusCode)
		setRoutingHeaders(c, chosen, decision)
		c.Data(resp.StatusCode, "application/json", errBody)
		return
	}

	setRoutingHeaders(c, chosen, decision)
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Status(http.StatusOK)
	c.Writer.Flush()

	var (
		ttftMs         float64
		streamedChunks int
		usagePrompt    int
		usageComp      int
		hasUsage       bool
		disconnected   bool
	)

	defer func() {
		if c.Request.Context().Err() != nil {
			disconnected = true
		}
		finalPrompt, finalComp := estPrompt, streamedChunks
		if hasUsage && !disconnected {
			finalPrompt = usagePrompt
			finalComp = usageComp
		}
		if !disconnected {
			h.scorer.RecordPrefixAffinity(prefixKey, chosen.Endpoint.NodeID)
		}
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, finalPrompt, finalComp, ttftMs, elapsedMs(tStart), disconnected, http.StatusOK)
	}()

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		select {
		case <-c.Request.Context().Done():
			disconnected = true
			return
		default:
		}
		line := scanner.Text()
		if strings.HasPrefix(line, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload != "" && payload != "[DONE]" {
				var chunk struct {
					Choices []struct {
						Delta struct {
							Content string `json:"content"`
						} `json:"delta"`
					} `json:"choices"`
					Usage *struct {
						PromptTokens     int `json:"prompt_tokens"`
						CompletionTokens int `json:"completion_tokens"`
					} `json:"usage"`
				}
				if json.Unmarshal([]byte(payload), &chunk) == nil {
					if len(chunk.Choices) > 0 && chunk.Choices[0].Delta.Content != "" {
						if ttftMs == 0 {
							ttftMs = elapsedMs(tStart)
							ttftHist.WithLabelValues(model, chosen.Endpoint.NodeID).Observe(ttftMs / 1000.0)
						}
						streamedChunks++
					}
					if chunk.Usage != nil {
						usagePrompt = chunk.Usage.PromptTokens
						usageComp = chunk.Usage.CompletionTokens
						hasUsage = true
					}
				}
			}
		}

		if _, wErr := fmt.Fprintf(c.Writer, "%s\n", line); wErr != nil {
			disconnected = true
			return
		}
		if line == "" {
			c.Writer.Flush()
		}
	}
	c.Writer.Flush()
	if c.Request.Context().Err() != nil {
		disconnected = true
	}
}

func (h *Handler) settleAndLog(
	tenantID, reqID, model, nodeID, gpuModel string,
	promptTok, compTok int,
	ttftMs, totalLatMs float64,
	disconnected bool,
	statusCode int,
) {
	totalTok := promptTok + compTok
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, _ = h.meter.Settle(ctx, tenantID, reqID, int64(totalTok))

	reqCounter.WithLabelValues(model, nodeID, gpuModel, strconv.Itoa(statusCode), strconv.FormatBool(disconnected)).Inc()
	if promptTok > 0 {
		tokensCounter.WithLabelValues(tenantID, nodeID, gpuModel, "prompt").Add(float64(promptTok))
	}
	if compTok > 0 {
		tokensCounter.WithLabelValues(tenantID, nodeID, gpuModel, "completion").Add(float64(compTok))
	}
	h.ledger.Enqueue(meter.UsageRecord{
		RequestID:        reqID,
		TenantID:         tenantID,
		Model:            model,
		TargetSlot:       nodeID,
		GPUModel:         gpuModel,
		PromptTokens:     promptTok,
		CompletionTokens: compTok,
		TotalTokens:      totalTok,
		TTFTMs:           ttftMs,
		TotalLatencyMs:   totalLatMs,
		Disconnected:     disconnected,
		StatusCode:       statusCode,
	})
}

func setRoutingHeaders(c *gin.Context, chosen router.BackendState, dec router.RouteDecision) {
	c.Header("X-Selected-Node", chosen.Endpoint.NodeID)
	c.Header("X-Selected-GPU", chosen.Endpoint.GPUModel)
	c.Header("X-Route-Score", fmt.Sprintf("%.2f", dec.Score))
	c.Header("X-Routing-Policy", dec.Policy)
}

func injectStreamIncludeUsage(rawBody []byte) []byte {
	var m map[string]any
	if err := json.Unmarshal(rawBody, &m); err != nil {
		return rawBody
	}
	opts, _ := m["stream_options"].(map[string]any)
	if opts == nil {
		opts = make(map[string]any)
	}
	opts["include_usage"] = true
	m["stream_options"] = opts
	out, err := json.Marshal(m)
	if err != nil {
		return rawBody
	}
	return out
}

func estimatePromptAndPrefix(parsed parsedChatRequest) (int, string) {
	var totalText strings.Builder
	var prefixSrc string
	for i, msg := range parsed.Messages {
		s, ok := msg.Content.(string)
		if !ok {
			b, _ := json.Marshal(msg.Content)
			s = string(b)
		}
		if i == 0 || strings.EqualFold(msg.Role, "system") {
			if prefixSrc == "" {
				prefixSrc = s
			}
		}
		totalText.WriteString(s)
		totalText.WriteByte(' ')
	}
	est := utf8.RuneCountInString(totalText.String())/2 + 12
	if est < 16 {
		est = 16
	}
	return est, prefixSrc
}

func extractBearer(auth string) string {
	const prefix = "Bearer "
	if strings.HasPrefix(auth, prefix) {
		return strings.TrimSpace(strings.TrimPrefix(auth, prefix))
	}
	return strings.TrimSpace(auth)
}

func elapsedMs(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}
