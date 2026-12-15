// Package proxy 处理 OpenAI 兼容请求、上游转发和用量结算。
package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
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
	failovers         = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hetero_gateway_route_failover_total", Help: "Requests with a second upstream attempt."}, []string{"outcome"})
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
	// 从开始转发到首个有效增量刷新成功，包含切换上游的时间。
	ttftHist = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "hetero_gateway_ttft_seconds",
			Help:    "Seconds from forwarding to the first flushed text, reasoning or tool delta.",
			Buckets: []float64{0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"model", "node_id"},
	)
	firstDeltaHist = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "hetero_gateway_first_delta_seconds",
		Help:    "Seconds from forwarding to the first flushed delta of each kind.",
		Buckets: prometheus.ExponentialBuckets(0.02, 2, 13),
	}, []string{"model", "node_id", "kind"})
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
	prometheus.MustRegister(failovers, settlementCounter, reqCounter, ttftHist, firstDeltaHist, tokensCounter)
}

// statusClientClosedRequest 对齐 nginx 499：客户端在响应结束前主动断连。
const statusClientClosedRequest = 499

const maxRequestBytes = 32 << 20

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
	cfg                 config.Config
	registry            *router.DiscoveryRegistry
	scorer              *router.Scorer
	meter               QuotaMeter
	ledger              TenantLedger
	client              *http.Client
	gpuAllocationSynced func() bool
}

// SetGPUAllocationSynced 设置 GPUAllocation 同步状态检查函数，供 /healthz 返回。
func (h *Handler) SetGPUAllocationSynced(fn func() bool) {
	h.gpuAllocationSynced = fn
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

// Healthz 处理存活与就绪探针，返回当前已注册后端数量。
// 这里不检查后端健康度，避免个别节点故障导致网关 Pod 被误杀。
func (h *Handler) Healthz(c *gin.Context) {
	body := gin.H{"status": "ok", "backends": len(h.registry.Snapshot())}
	if h.gpuAllocationSynced != nil {
		body["gpuallocation_synced"] = h.gpuAllocationSynced()
	}
	c.JSON(http.StatusOK, body)
}

// ListModels 聚合所有健康且在线后端所服务的模型，兼容 /v1/models 协议。
// 用 seen 去重：同一模型由多个节点提供时只返回一条记录。
func (h *Handler) ListModels(c *gin.Context) {
	seen := make(map[string]map[string]any)
	for _, b := range h.registry.Snapshot() {
		// 只暴露 online 槽位，避免把离线/异常节点上的模型卖给客户端。
		if !b.Routable() {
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
	body := gin.H{"backends": h.registry.Snapshot()}
	if factor := h.scorer.OmittedFactor(); factor != "" {
		body["omitted_factor"] = factor
	}
	c.JSON(http.StatusOK, body)
}

// AdminRegisterNode 注册或更新一个远端异构节点 agent 的地址。
// 注册请求的取消不能影响无关节点的探测。
func (h *Handler) AdminRegisterNode(c *gin.Context) {
	var ep config.BackendEndpoint
	if err := c.ShouldBindJSON(&ep); err != nil || strings.TrimRight(strings.TrimSpace(ep.URL), "/") == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid backend endpoint payload"})
		return
	}
	ep = h.registry.Register(ep)
	h.registry.PollNode(c.Request.Context(), ep.NodeID)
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

// 预扣成功后，即使找不到可用节点，也要结算并释放冻结额度。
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

	// 分块请求可能没有 Content-Length，必须在预扣前读到 EOF 或检测到超限。
	rawBody, err := readChatRequest(c, maxRequestBytes)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "chat request too large"})
			return
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
		return
	}
	var parsed parsedChatRequest
	if err := json.Unmarshal(rawBody, &parsed); err != nil || parsed.Model == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid chat completion JSON payload"})
		return
	}

	// 预扣量由输入估算值和输出上限组成。未指定输出上限时按 256 Token 预扣。
	maxOut, rawBody, err := outputLimit(parsed, rawBody)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	estPrompt, prefixSrc := estimatePromptAndPrefix(parsed, h.cfg.ImageTokens[parsed.Model])
	tokenized := false
	if endpoint := h.cfg.TokenizerURLs[parsed.Model]; endpoint != "" {
		n, err := countPrompt(c.Request.Context(), endpoint, rawBody)
		if c.Request.Context().Err() != nil {
			c.Status(statusClientClosedRequest)
			return
		}
		if err != nil {
			log.Printf("prompt tokenization failed: %v", err)
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "prompt tokenization unavailable"})
			return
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
		return
	}
	reserveTokens := int64(estPrompt + maxOut*choices)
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
	var prefixKey string
	if prefixSrc != "" && len(parsed.Messages) > 0 {
		prefixKey = router.ComputePrefixKey(parsed.Model, parsed.Messages[0].Role, prefixSrc)
	}
	decision, err := h.registry.SelectAndAcquire(h.scorer, router.RouteRequest{
		Model:        parsed.Model,
		PromptTokens: estPrompt,
		SLA:          c.GetHeader("X-SLA"),
		Policy:       policy,
		PrefixKey:    prefixKey,
		PrefixTokens: utf8.RuneCountInString(prefixSrc) / 2,
	})
	if err != nil {
		if h.cfg.RoutingTrace {
			log.Printf("route request=%s no eligible backend excluded=%v", reqID, decision.Excluded)
		}
		// 无可用后端时也必须结算，把预扣额度退还租户。
		h.settleAndLog(tenant.TenantID, reqID, parsed.Model, "none", "none", upstreamResult{status: http.StatusServiceUnavailable}, 0)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		return
	}

	start := time.Now()
	var attempts []attemptTrace
	resp, chosen, status := h.openUpstream(c.Request.Context(), decision.Candidates, parsed.Model, rawBody, parsed.Stream, &attempts)
	ep := chosen.Endpoint
	result := upstreamResult{status: status, disconnected: status == statusClientClosedRequest}
	if resp != nil {
		setRoutingHeaders(c, chosen, decision, h.cfg.RoutingTrace)
		result, err = forwardResponse(c, resp, ep.NodeID, parsed.Model, estPrompt, parsed.Stream, start)
		resp.Body.Close()
		if err != nil {
			if c.Request.Context().Err() != nil {
				result.status = statusClientClosedRequest
			} else if errors.Is(err, errResponseTooLarge) {
				// 超出本地读取限制不能说明节点不可用。未交付响应时退还预扣并记录核对信息。
				result.status = http.StatusBadGateway
				log.Printf("usage reconciliation required tenant=%q request=%q node=%q: %v", tenant.TenantID, reqID, ep.NodeID, err)
			} else {
				result.status = h.upstreamFailure(c.Request.Context(), chosen, err)
			}
			result.disconnected = result.status == statusClientClosedRequest
		}
		h.registry.Release(chosen, result.status == http.StatusOK)
	}
	if len(attempts) > 1 {
		outcome := "failed"
		if result.status == http.StatusOK {
			outcome = "success"
		}
		failovers.WithLabelValues(outcome).Inc()
	}
	if h.cfg.RoutingTrace {
		trace, traceErr := json.Marshal(gin.H{"request_id": reqID, "policy": decision.Policy, "selected_node": ep.NodeID, "excluded": decision.Excluded, "attempts": attempts, "candidates": decision.Scores, "status": result.status, "ttft_ms": result.ttft})
		if traceErr != nil {
			log.Printf("encode decision request=%s: %v", reqID, traceErr)
		} else {
			log.Printf("route %s", trace)
		}
	}
	if tokenized {
		switch result.source {
		case "stream_token_ids":
			result.source = "tokenized_prompt_stream_ids"
		case "estimated_stream":
			result.source = "tokenized_prompt_estimated_stream"
		case "estimated_prompt":
			result.source = "tokenized_prompt"
		}
	}
	if result.status == http.StatusOK {
		h.scorer.RecordPrefixAffinity(prefixKey, ep.NodeID, chosen.EndpointGeneration)
	}
	h.settleAndLog(tenant.TenantID, reqID, parsed.Model, ep.NodeID, ep.GPUModel, result, elapsedMs(start))
	if !result.disconnected && !c.Writer.Written() {
		c.JSON(result.status, gin.H{"error": http.StatusText(result.status)})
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
	result upstreamResult, totalLatMs float64,
) {
	promptTok, compTok := result.prompt, result.completion
	disconnected, statusCode := result.disconnected, result.status
	source := result.source
	if source == "" {
		source = "unknown"
	}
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
		TTFTMs:           result.ttft,
		UsageSource:      source,
		TotalLatencyMs:   totalLatMs,
		Disconnected:     disconnected,
		StatusCode:       statusCode,
	}
	if result.reported != nil {
		rec.UpstreamPromptTokens = result.reported.Prompt
		rec.UpstreamCompletionTokens = result.reported.Completion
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
func setRoutingHeaders(c *gin.Context, chosen router.BackendState, dec router.RouteDecision, trace bool) {
	c.Header("X-Selected-Node", chosen.Endpoint.NodeID)
	c.Header("X-Selected-GPU", chosen.Endpoint.GPUModel)
	for _, score := range dec.Scores {
		if score.Node == chosen.Endpoint.NodeID {
			c.Header("X-Route-Score", fmt.Sprintf("%.2f", score.Total))
			break
		}
	}
	// 仅在独立实验环境开启，避免向普通租户暴露其他节点的负载。
	if trace {
		raw, err := json.Marshal(dec.Scores)
		if err != nil {
			log.Printf("encode routing trace: %v", err)
		} else if len(raw) <= 6144 {
			c.Header("X-Route-Candidates", string(raw))
		}
	}
	c.Header("X-Routing-Policy", dec.Policy)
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
