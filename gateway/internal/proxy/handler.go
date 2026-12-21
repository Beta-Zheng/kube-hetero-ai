// Package proxy 处理 OpenAI 兼容请求、上游转发和用量结算。
package proxy

import (
	"context"
	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/charm/kube-hetero-ai/gateway/internal/meter"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/charm/kube-hetero-ai/gateway/internal/timing"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"log"
	"net/http"
	"strings"
	"time"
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

// 预扣成功后，即使找不到可用节点，也要结算并释放冻结额度。
func (h *Handler) ChatCompletions(c *gin.Context) {
	defer timing.Request.Since(time.Now())
	// API key 同时兼容标准 "Bearer xxx" 与裸 token 两种写法。
	apiKey := extractBearer(c.GetHeader("Authorization"))
	lookupStart := time.Now()
	tenant, ok, err := h.ledger.LookupTenant(c.Request.Context(), apiKey)
	timing.Tenant.Since(lookupStart)
	if err != nil {
		log.Printf("tenant lookup failed: %v", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tenant lookup unavailable"})
		return
	}
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid or missing API key"})
		return
	}

	chat := h.prepareChat(c)
	if chat == nil {
		return
	}
	reserveTokens := chat.reserveTokens
	reqID := "req-" + uuid.New().String()
	// 把请求 ID 回传给客户端，便于跨日志/账单追踪同一请求。
	c.Header("X-Request-ID", reqID)

	// 配额不足和限流返回 429。账单积压或计量服务不可用时返回 503。
	reserveStart := time.Now()
	resv, err := h.meter.Reserve(c.Request.Context(), tenant.TenantID, reqID, reserveTokens)
	timing.Reserve.Since(reserveStart)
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

	h.executeChat(c, tenant.TenantID, reqID, chat)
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
