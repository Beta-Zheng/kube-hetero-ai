// Package proxy 实现网关的 HTTP 处理层：对外暴露 OpenAI 兼容的推理接口与运维管理接口，
// 对内串联鉴权、原子配额预扣、智能路由、上游转发（含 SSE 流式）、结算与可观测性埋点。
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

// maxChatPayloadBytes 放宽至 32MiB，容纳长上下文提示词与多模态高分辨率 Base64 图像负载。
const maxChatPayloadBytes = 32 << 20

// upstreamHTTPTimeout 覆盖包含长思考链或冷启动长上下文 Prefill 在内的流式读取总时长（秒）。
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
// 上游超时包含整个流式响应，每请求复用同一个 client 以复用连接池。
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

// parsedChatRequest 只抽取路由与预估所需的最小字段集，
// 其余请求体原样透传给上游，避免 Gateway 与上游模型协议产生耦合。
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

// ChatCompletions 是核心入口：鉴权 → 预扣配额 → 智能选路 → 转发 → 结算。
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

	// 限制请求体为 maxChatPayloadBytes，防止异常超大 payload 耗尽网关内存。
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

	// 预估提示 token + 最大输出作为预扣量：宁可多扣（后续按实际结算退还），
	// 也不能少扣导致长回复超额用掉租户余额。
	estPrompt, prefixSrc := estimatePromptAndPrefix(parsed)
	maxOut := parsed.MaxTokens
	if maxOut <= 0 {
		maxOut = 256
	}
	reserveTokens := int64(estPrompt + maxOut)
	reqID := "req-" + uuid.New().String()
	// 把请求 ID 回传给客户端，便于跨日志/账单追踪同一请求。
	c.Header("X-Request-ID", reqID)

	// 原子预扣：限流不通过或余额不足时直接 429，不会转发给上游。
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

	// 请求头可覆盖默认路由策略，便于灰度实验不同策略。
	policy := c.GetHeader("X-Routing-Policy")
	if policy == "" {
		policy = h.cfg.DefaultRoutingPolicy
	}
	// 对系统/首条消息做哈希，作为前缀亲和键提升缓存命中率。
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

// handleUnary 处理非流式推理请求：按评分顺序最多尝试两个候选节点，
// 失败即标记不健康（被动熔断）并切换下一个；成功后解析上游 usage 做精确结算。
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
	// 最多尝试两个候选：在故障切换收益与重试放大流量之间取平衡。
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
			// 传输错误说明节点不可达，立即熔断，让后续请求跳过它。
			lastErr = err
			if c.Request.Context().Err() != nil {
				// The client hung up before the upstream answered; that is not a backend fault.
				h.settleAndLog(tenant.TenantID, reqID, model, cand.Endpoint.NodeID, cand.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), true, statusClientClosedRequest)
				return
			}
			h.registry.MarkUnhealthy(cand.Endpoint.NodeID, err.Error())
			continue
		}
		// 5xx（从 502 起）视为上游故障；4xx 是业务错误，原样回传不切换节点。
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

	// 同样限制为 maxChatPayloadBytes，避免异常上游返回超大响应打爆网关。
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxChatPayloadBytes))
	if err != nil {
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, 0, 0, 0, elapsedMs(tStart), false, http.StatusBadGateway)
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed reading upstream response"})
		return
	}

	// 默认回退到本地预估值；仅当上游 200 且带合法 usage 时才用精确值覆盖。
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

	// 只有成功请求才固化前缀亲和，避免把流量粘到曾失败过的节点。
	if resp.StatusCode == http.StatusOK {
		h.scorer.RecordPrefixAffinity(prefixKey, chosen.Endpoint.NodeID)
	}
	latMs := elapsedMs(tStart)
	h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, promptTok, compTok, latMs, latMs, false, resp.StatusCode)
	// 把选路结果暴露给客户端，便于观测与Debug。
	setRoutingHeaders(c, chosen, decision)
	c.Data(resp.StatusCode, "application/json", body)
}

// handleStream 处理 SSE 流式推理请求。
// 先注入 stream_options.include_usage 以从最后一个 chunk 拿到精确 token 用量；
// 逐行透传上游数据并测量首 token 延迟；客户端断连时改为按估算用量结算。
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
	// 强制上游在流末返回 usage，否则断连场景下无法精确计费。
	injectedBody := injectStreamIncludeUsage(rawBody)

	var resp *http.Response
	var chosen router.BackendState
	var lastErr error

	// 与非流式一致：最多两次尝试，传输错误或 5xx 立即熔断并切换候选。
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
				// The client hung up before the upstream answered; that is not a backend fault.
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

	// 上游返回业务错误时按 JSON 原样透传，不进入 SSE 流处理。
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

	// streamedChunks 按内容块数近似输出 token；usage* 保存上游显式回报的精确值。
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
		// 断连不固化亲和，避免把后续请求粘到可能被中断的节点。
		if !disconnected {
			h.scorer.RecordPrefixAffinity(prefixKey, chosen.Endpoint.NodeID)
		}
		h.settleAndLog(tenant.TenantID, reqID, model, chosen.Endpoint.NodeID, chosen.Endpoint.GPUModel, finalPrompt, finalComp, ttftMs, elapsedMs(tStart), disconnected, http.StatusOK)
	}()

	// 放大 Scanner 上限到 4MB：长文本单条 SSE 数据可能远超默认 64KB。
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		// 每个 chunk 都检查断连，及时停止读取并让 defer 走断连结算分支。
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
					// vLLM (--reasoning-parser) 输出 delta.reasoning，llama-server 输出 delta.reasoning_content；
					// 同时纳入 tool_calls 增量，避免客户端在思考或工具参数生成阶段断连时漏计 token 与 TTFT。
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

		// 原样透传上游行，不重组 JSON，保持 SSE 协议兼容性。
		if _, wErr := fmt.Fprintf(c.Writer, "%s\n", line); wErr != nil {
			// 写回失败说明客户端已断开，停止从上游拉取。
			disconnected = true
			return
		}
		// SSE 以空行分隔事件，遇到空行立即 flush 保证实时性。
		if line == "" {
			c.Writer.Flush()
		}
	}
	c.Writer.Flush()
	// 流自然结束也可能恰好发生断连，最后再校验一次 context。
	if c.Request.Context().Err() != nil {
		disconnected = true
	}
}

// 只重试传输故障。两次尝试共用独立的总预算，不能继承已取消的 HTTP 请求。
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

// settleAndLog 统一收尾：调用 Redis 结算预扣、更新 Prometheus 指标、入队异步账单。
// 结算使用独立 context，保证即使客户端请求 ctx 已取消也能完成扣费与差额退还。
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
// 使上游在最后一个 chunk 携带精确 token 统计。
// 解析或序列化失败时原样返回请求体，宁可少统计也不能破坏用户请求。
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

// estimatePromptAndPrefix 用字符数近似估算提示 token（约每 2 个 rune 算 1 token），
// 并提取第一条或 system 消息作为前缀亲和键。
// 多模态 content 数组中若含 Base64 data:image，按每图固定 1024 tokens 估算，避免将数 MB 图像编码误算为数十万文本 token 触发 429 误拒。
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
