// Package proxy 处理 OpenAI 兼容请求、上游转发和用量结算。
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
	settlementCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hetero_gateway_settlement_attempts_total",
		Help: "Redis settlement attempts by result, including reservation recovery.",
	}, []string{"result"})
	// reqCounter 按模型、节点、GPU、状态码、是否断连统计推理请求量，
	// 用于观察各后端流量分布与失败/断连比例。
	reqCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hetero_gateway_requests_total",
			Help: "Total inference requests processed by KubeHetero-AI gateway.",
		},
		[]string{"model", "node_id", "gpu_model", "status", "disconnected"},
	)
	// ttftHist 记录网关侧观测到的端到端首 token 延迟（秒），
	// 分桶覆盖 20ms 到 5s，便于评估实时性 SLA。
	ttftHist = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "hetero_gateway_ttft_seconds",
			Help:    "End-to-end TTFT observed at the gateway in seconds.",
			Buckets: []float64{0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"model", "node_id"},
	)
	// tokensCounter 按租户、节点、GPU 与 token 类型统计计费 token 量，
	// 与账本中的用量记录相互印证。
	tokensCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hetero_gateway_tokens_total",
			Help: "Total billed tokens processed by the gateway.",
		},
		[]string{"tenant_id", "node_id", "gpu_model", "type"},
	)
)

// init 把网关自定义指标注册到默认 Prometheus registry，供 /metrics 端点抓取。
func init() {
	prometheus.MustRegister(settlementCounter, reqCounter, ttftHist, tokensCounter)
}

// statusClientClosedRequest 对齐 nginx 499：客户端在响应结束前主动断连。
const statusClientClosedRequest = 499

// 含 Base64 图片的请求和非流式响应共用读取上限。
const maxChatPayloadBytes = 32 << 20

// 超时从发起请求算起，包含读取整个 SSE 响应的时间。
const upstreamHTTPTimeout = 300 * time.Second

// QuotaMeter 是 proxy 依赖的 meter.RedisMeter 配额接口子集。
type QuotaMeter interface {
	Reserve(ctx context.Context, tenantID, requestID string, reserveTokens int64) (meter.ReserveResult, error)
	SettleWithUsage(ctx context.Context, tenantID, requestID string, actualTokens int64, rec *meter.UsageRecord) (meter.SettleResult, error)
}

// TenantLedger 是 proxy 依赖的 meter.Ledger 账本接口子集。
type TenantLedger interface {
	LookupTenant(ctx context.Context, apiKey string) (meter.TenantQuota, bool, error)
	UpsertTenantQuota(ctx context.Context, q meter.TenantQuota) error
	Enqueue(rec meter.UsageRecord) error
	ComputeCostUSD(string, int, int) float64
}

// Handler 把 HTTP 端点与推理代理、FinOps 配额管理、运维管理 API 串联起来。
// 所有请求共用 HTTP 连接池。
type Handler struct {
	cfg      config.Config
	registry *router.DiscoveryRegistry
	scorer   *router.Scorer
	meter    QuotaMeter
	ledger   TenantLedger
	client   *http.Client
}

// NewHandler 用配置、注册中心、评分器、计量器与账本构造代理 Handler。
func NewHandler(cfg config.Config, reg *router.DiscoveryRegistry, sc *router.Scorer, rm QuotaMeter, ld TenantLedger) *Handler {
	return &Handler{
		cfg:      cfg,
		registry: reg,
		scorer:   sc,
		meter:    rm,
		ledger:   ld,
		client:   &http.Client{Timeout: upstreamHTTPTimeout},
	}
}

// 网关只解析路由和预扣所需的字段，转发时保留未知字段。
type parsedChatRequest struct {
	Model     string `json:"model"`
	Stream    bool   `json:"stream"`
	MaxTokens int    `json:"max_tokens"`
	Messages  []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
}

// Healthz 处理存活与就绪探针，返回当前已注册后端数量。
// 这里不检查后端健康度，避免个别节点故障导致网关 Pod 被误杀。
func (h *Handler) Healthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok", "backends": len(h.registry.Snapshot())})
}

// ListModels 聚合所有健康且在线后端所服务的模型，兼容 /v1/models 协议。
// 用 seen 去重：同一模型由多个节点提供时只返回一条记录。
func (h *Handler) ListModels(c *gin.Context) {
	seen := make(map[string]map[string]any)
	for _, b := range h.registry.Snapshot() {
		// 只暴露 online 槽位，避免把离线/异常节点上的模型卖给客户端。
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

// AdminBackends 输出注册中心的实时后端状态与遥测数据，供运维排查。
func (h *Handler) AdminBackends(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"backends": h.registry.Snapshot()})
}

// AdminRegisterNode 注册或更新一个远端异构节点 agent 的地址。
// 注册后立即 PollAll 探测一次，使新节点能尽快进入路由候选集而非等待下个探测周期。
func (h *Handler) AdminRegisterNode(c *gin.Context) {
	var ep config.BackendEndpoint
	if err := c.ShouldBindJSON(&ep); err != nil || ep.URL == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid backend endpoint payload"})
		return
	}
	h.registry.Register(ep)
	h.registry.PollAll(c.Request.Context())
	// 动态注册的节点同样需要初始化零值指标序列，确保其 Grafana rate() 面板立即可见。
	PrimeMetrics([]config.BackendEndpoint{ep})
	c.JSON(http.StatusOK, gin.H{"status": "registered", "node_id": ep.NodeID})
}

// AdminUpsertTenantQuota 在 PostgreSQL 与 Redis 中创建或重置租户配额。
// 未提供的 RPM/TPM 上限会补默认值，防止因漏传配置把租户限流成 0。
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

// 预扣成功后，即使找不到可用节点，也要结算并释放冻结额度。
// 非流式与流式分别走 handleUnary / handleStream，但共享同一套限流与结算语义。
func (h *Handler) ChatCompletions(c *gin.Context) {
	// API key 同时兼容标准 "Bearer xxx" 与裸 token 两种写法。
	apiKey := extractBearer(c.GetHeader("Authorization"))
	tenant, ok, err := h.ledger.LookupTenant(c.Request.Context(), apiKey)
	if err != nil {
		log.Printf("tenant lookup failed: %v", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tenant lookup unavailable"})
		return
	}
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid or missing API key"})
		return
	}

	// 只解析读取上限以内的内容。超出部分不会触发单独的 HTTP 413。
	rawBody, err := io.ReadAll(io.LimitReader(c.Request.Body, maxChatPayloadBytes))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
		return
	}
	var parsed parsedChatRequest
	if err := json.Unmarshal(rawBody, &parsed); err != nil || parsed.Model == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid chat completion JSON payload"})
		return
	}

	// 预扣量由输入估算值和输出上限组成。未指定输出上限时按 256 Token 预扣。
	estPrompt, prefixSrc := estimatePromptAndPrefix(parsed)
	maxOut := parsed.MaxTokens
	if maxOut <= 0 {
		maxOut = 256
	}
	reserveTokens := int64(estPrompt + maxOut)
	reqID := "req-" + uuid.New().String()
	// 把请求 ID 回传给客户端，便于跨日志/账单追踪同一请求。
	c.Header("X-Request-ID", reqID)

	// 配额不足和限流返回 429。账单积压或计量服务不可用时返回 503。
	resv, err := h.meter.Reserve(c.Request.Context(), tenant.TenantID, reqID, reserveTokens)
	if err != nil {
		// 请求 ID 由本次调用生成，尚未转发。响应丢失时只释放同一 ID 已存在的预扣。
		log.Printf("quota reserve tenant=%q request=%q reserved=%d error=%v", tenant.TenantID, reqID, reserveTokens, err)
		h.settleQuota(tenant.TenantID, reqID, 0, nil)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "quota reservation unavailable"})
		return
	}
	if !resv.Allowed {
		switch resv.Reason {
		case "LEDGER_BACKLOG", "RESERVATION_CONFLICT", "ALREADY_SETTLED", "TENANT_NOT_INITIALIZED":
			log.Printf("quota reserve tenant=%q request=%q reason=%s", tenant.TenantID, reqID, resv.Reason)
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "quota reservation unavailable"})
			return
		case "INVALID_RESERVATION":
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid reservation size"})
			return
		}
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

	// 请求未指定路由策略时使用网关配置。
	policy := c.GetHeader("X-Routing-Policy")
	if policy == "" {
		policy = h.cfg.DefaultRoutingPolicy
	}
	// 相同前缀优先发往上次处理该前缀的节点。
	prefixKey := router.ComputePrefixKey(prefixSrc)
	decision, err := h.scorer.Select(h.registry.Snapshot(), router.RouteRequest{
		Model:        parsed.Model,
		PromptTokens: estPrompt,
		SLA:          c.GetHeader("X-SLA"),
		Policy:       policy,
		PrefixKey:    prefixKey,
	})
	if err != nil {
		// 无可用后端时也必须结算，把预扣额度退还租户。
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

// 非流式响应缺少 usage 时使用本地估算值。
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
	// 限制重试次数，避免单个请求同时增加多个节点的负载。
	maxAttempts := 2
	if len(decision.Candidates) < maxAttempts {
		maxAttempts = len(decision.Candidates)
	}

	var resp *http.Response
	var chosen router.BackendState
	var lastErr error

	for i := 0; i < maxAttempts; i++ {
		cand := decision.Candidates[i]
		// 继承客户端 context，客户端断连时上游请求也会被取消。
		upReq, _ := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, cand.Endpoint.URL+"/v1/chat/completions", bytes.NewReader(rawBody))
		upReq.Header.Set("Content-Type", "application/json")
		r, err := h.client.Do(upReq)
		if err != nil {
			lastErr = err
			if c.Request.Context().Err() != nil {
				// 客户端取消请求不计入节点故障。
				h.settleAndLog(tenant.TenantID, reqID, model, cand.Endpoint.NodeID, cand.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), true, statusClientClosedRequest)
				return
			}
			h.registry.MarkUnhealthy(cand.Endpoint.NodeID, err.Error())
			continue
		}
		// 上游返回 502 及以上状态码时尝试下一个节点。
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
		// 所有候选都失败：按 502 结算（预扣会被退还）并返回上游最后错误。
		h.settleAndLog(tenant.TenantID, reqID, model, decision.Selected.Endpoint.NodeID, decision.Selected.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, http.StatusBadGateway)
		c.JSON(http.StatusBadGateway, gin.H{"error": fmt.Sprintf("all upstream candidates failed: %v", lastErr)})
		return
	}
	defer resp.Body.Close()

	// LimitReader 到达上限就返回 EOF，无法区分完整响应和截断响应。
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxChatPayloadBytes))
	if err != nil {
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, http.StatusBadGateway)
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed reading upstream response"})
		return
	}

	// 成功响应中有 usage 时使用上游统计，否则保留估算值。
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

	// 只为成功请求记录前缀与节点的对应关系。
	if resp.StatusCode == http.StatusOK {
		h.scorer.RecordPrefixAffinity(prefixKey, chosen.Endpoint.NodeID)
	}
	latMs := elapsedMs(tStart)
	h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, promptTok, compTok, latMs, latMs, false, resp.StatusCode)
	setRoutingHeaders(c, chosen, decision)
	c.Data(resp.StatusCode, "application/json", body)
}

// SSE 一旦开始写入客户端，切换上游会重复输出已发送的内容。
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
	// 请求上游在流结束时返回 usage，客户端提前断开时可能收不到该字段。
	injectedBody := injectStreamIncludeUsage(rawBody)

	var resp *http.Response
	var chosen router.BackendState
	var lastErr error

	// 只在开始转发 SSE 前尝试其他节点。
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
			if c.Request.Context().Err() != nil {
				// 客户端取消请求不计入节点故障。
				h.settleAndLog(tenant.TenantID, reqID, model, cand.Endpoint.NodeID, cand.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), true, statusClientClosedRequest)
				return
			}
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

	// 上游返回业务错误时按 JSON 原样转发，不进入 SSE 流处理。
	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, resp.StatusCode)
		setRoutingHeaders(c, chosen, decision)
		c.Data(resp.StatusCode, "application/json", errBody)
		return
	}

	setRoutingHeaders(c, chosen, decision)
	// SSE 必需响应头：关闭缓冲以便 token 逐块送达客户端。
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Status(http.StatusOK)
	c.Writer.Flush()

	// streamedChunks 在写客户端前累加，不能用它判断客户端收到多少 Token。
	var (
		ttftMs         float64
		streamedChunks int
		usagePrompt    int
		usageComp      int
		hasUsage       bool
		disconnected   bool
	)

	// 用 defer 集中结算：正常读完、客户端断连、写回失败等所有退出路径都会执行。
	defer func() {
		if c.Request.Context().Err() != nil {
			disconnected = true
		}
		finalPrompt, finalComp := estPrompt, streamedChunks
		// 断连时通常收不到最终 usage chunk，改用预估值与已收到的块数结算。
		if hasUsage && !disconnected {
			finalPrompt = usagePrompt
			finalComp = usageComp
		}
		// 客户端断连时不更新前缀与节点的对应关系。
		if !disconnected {
			h.scorer.RecordPrefixAffinity(prefixKey, chosen.Endpoint.NodeID)
		}
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, finalPrompt, finalComp, ttftMs, elapsedMs(tStart), disconnected, http.StatusOK)
	}()

	// 单行 SSE 数据可能超过 Scanner 默认的 64 KiB 缓冲区。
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
							Content          string            `json:"content"`
							Reasoning        string            `json:"reasoning"`
							ReasoningContent string            `json:"reasoning_content"`
							ToolCalls        []json.RawMessage `json:"tool_calls"`
						} `json:"delta"`
					} `json:"choices"`
					Usage *struct {
						PromptTokens     int `json:"prompt_tokens"`
						CompletionTokens int `json:"completion_tokens"`
					} `json:"usage"`
				}
				if json.Unmarshal([]byte(payload), &chunk) == nil {
					// 不同引擎用 reasoning 或 reasoning_content 返回推理内容。
					// 同一事件的首个 choice 即使包含多个字段也只计一次。
					if len(chunk.Choices) > 0 {
						d := chunk.Choices[0].Delta
						if d.Content != "" || d.Reasoning != "" || d.ReasoningContent != "" || len(d.ToolCalls) > 0 {
							if ttftMs == 0 {
								ttftMs = elapsedMs(tStart)
								ttftHist.WithLabelValues(model, chosen.Endpoint.NodeID).Observe(ttftMs / 1000.0)
							}
							streamedChunks++
						}
					}
					// 上游在流末回报的 usage 优先于本地估算。
					if chunk.Usage != nil {
						usagePrompt = chunk.Usage.PromptTokens
						usageComp = chunk.Usage.CompletionTokens
						hasUsage = true
					}
				}
			}
		}

		// 保留原始 SSE 行，避免重新编码时丢失未知字段。
		if _, wErr := fmt.Fprintf(c.Writer, "%s\n", line); wErr != nil {
			disconnected = true
			return
		}
		// SSE 用空行标记事件结束，写完一个事件再刷新缓冲区。
		if line == "" {
			c.Writer.Flush()
		}
	}
	c.Writer.Flush()
	// 客户端可能在最后一次读取期间断开。
	if c.Request.Context().Err() != nil {
		disconnected = true
	}
}

// 传输失败最多重试一次。两次尝试共享 3 秒超时，不继承客户端的取消信号。
func (h *Handler) settleQuota(tenantID, reqID string, actual int64, rec *meter.UsageRecord) (*int64, string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for attempt := 1; attempt <= 2; attempt++ {
		result, err := h.meter.SettleWithUsage(ctx, tenantID, reqID, actual, rec)
		if err == nil {
			if result.Settled {
				settlementCounter.WithLabelValues("SETTLED").Inc()
				return &result.Charged, "SETTLED", result.Recorded
			}
			settlementCounter.WithLabelValues(result.Reason).Inc()
			if result.Reason == "ALREADY_SETTLED" {
				return &result.Charged, "SETTLED", result.Recorded
			}

			log.Printf("quota reconciliation required tenant=%q request=%q actual=%d reason=%s", tenantID, reqID, actual, result.Reason)
			return nil, result.Reason, false
		}
		settlementCounter.WithLabelValues("ERROR").Inc()
		var transport net.Error
		retry := attempt == 1 && ctx.Err() == nil && (errors.As(err, &transport) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF))
		log.Printf("quota settle tenant=%q request=%q actual=%d attempt=%d retry=%t error=%v", tenantID, reqID, actual, attempt, retry, err)
		if !retry {
			break
		}
	}
	return nil, "UNKNOWN", false
}

// 结算脚本已写入账单事件时，无需再次入队。
func (h *Handler) settleAndLog(
	tenantID, reqID, model, nodeID, gpuModel string,
	promptTok, compTok int,
	ttftMs, totalLatMs float64,
	disconnected bool,
	statusCode int,
) {
	totalTok := promptTok + compTok
	rec := meter.UsageRecord{
		RequestID:        reqID,
		TenantID:         tenantID,
		Model:            model,
		TargetSlot:       nodeID,
		GPUModel:         gpuModel,
		PromptTokens:     promptTok,
		CompletionTokens: compTok,
		TotalTokens:      totalTok,
		CostUSD:          h.ledger.ComputeCostUSD(gpuModel, promptTok, compTok),
		TTFTMs:           ttftMs,
		TotalLatencyMs:   totalLatMs,
		Disconnected:     disconnected,
		StatusCode:       statusCode,
	}
	charged, state, recorded := h.settleQuota(tenantID, reqID, int64(totalTok), &rec)
	if !recorded {
		rec.ChargedTokens, rec.SettlementState = charged, state
		if err := h.ledger.Enqueue(rec); err != nil {
			log.Printf("ledger reconciliation required tenant=%q request=%q actual=%d state=%s error=%v", tenantID, reqID, totalTok, state, err)
		}
	}
	reqCounter.WithLabelValues(model, nodeID, gpuModel, strconv.Itoa(statusCode), strconv.FormatBool(disconnected)).Inc()
	if promptTok > 0 {
		tokensCounter.WithLabelValues(tenantID, nodeID, gpuModel, "prompt").Add(float64(promptTok))
	}
	if compTok > 0 {
		tokensCounter.WithLabelValues(tenantID, nodeID, gpuModel, "completion").Add(float64(compTok))
	}
}

// setRoutingHeaders 把本次选路的节点、GPU、得分与策略写入响应头，便于客户端观测。
func setRoutingHeaders(c *gin.Context, chosen router.BackendState, dec router.RouteDecision) {
	c.Header("X-Selected-Node", chosen.Endpoint.NodeID)
	c.Header("X-Selected-GPU", chosen.Endpoint.GPUModel)
	c.Header("X-Route-Score", fmt.Sprintf("%.2f", dec.Score))
	c.Header("X-Routing-Policy", dec.Policy)
}

// injectStreamIncludeUsage 在流式请求中设置 stream_options.include_usage=true，
// 上游支持该选项时，最后一个事件会包含用量统计。
// 无法修改请求体时仍转发原始请求。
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

// 文本按每两个 Unicode 字符约一个 Token 估算。
// 前缀取首条消息或系统消息中的文本。
// 每个 image_url 暂按 1024 Token 预扣。远程 URL 和 Base64 图片使用相同估算值。
func estimatePromptAndPrefix(parsed parsedChatRequest) (int, string) {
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
					continue
				}
				switch m["type"] {
				case "text":
					if t, ok := m["text"].(string); ok {
						parts.WriteString(t)
						parts.WriteByte(' ')
					}
				case "image_url":
					imageTokens += 1024
				}
			}
			s = parts.String()
		default:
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
	est := utf8.RuneCountInString(totalText.String())/2 + imageTokens + 12
	if est < 16 {
		est = 16
	}
	return est, prefixSrc
}

// extractBearer 提取 API key：优先按标准 Bearer 前缀解析，
// 同时兼容直接传裸 token 的客户端。
func extractBearer(auth string) string {
	const prefix = "Bearer "
	if strings.HasPrefix(auth, prefix) {
		return strings.TrimSpace(strings.TrimPrefix(auth, prefix))
	}
	return strings.TrimSpace(auth)
}

// elapsedMs 返回自 start 起的毫秒数（保留小数），用于 TTFT 与总时延统计。
func elapsedMs(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}
