// Package router 探测推理节点并按请求选择可用后端。
package router

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/prometheus/client_golang/prometheus"
)

// backendHealthyGauge 按节点/GPU/厂商暴露后端健康度（1=健康，0=不健康），
// 主动探测与被动熔断都会更新它。
var backendHealthyGauge = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "hetero_gateway_backend_healthy",
		Help: "Health status of registered heterogeneous backend slots (1=healthy, 0=unhealthy).",
	},
	[]string{"node_id", "gpu_model", "vendor"},
)

// init 注册后端健康度指标到默认 Prometheus registry。
func init() {
	prometheus.MustRegister(backendHealthyGauge)
}

// ModelDeployment 描述节点上单个已加载模型的实测部署规格（显存、量化、卸载与可选实测时延）。
// 网关优先采用节点声明值，未声明时才回落到硬件默认估算。
type ModelDeployment struct {
	RequiredVRAMGB  float64 `json:"required_vram_gb"`
	Quantization    string  `json:"quantization,omitempty"`
	Offload         string  `json:"offload,omitempty"`
	TPOTMs          float64 `json:"tpot_ms,omitempty"`
	PrefillMsPerTok float64 `json:"prefill_ms_per_tok,omitempty"`
}

// BackendState 保存单个后端槽位的实时遥测与健康状态。
// Healthy 由主动探测结果与被动熔断共同决定；ConsecutiveFailures 达到阈值后被摘流。
type BackendState struct {
	Deployments         map[string]ModelDeployment `json:"model_deployments,omitempty"`
	Endpoint            config.BackendEndpoint     `json:"endpoint"`
	Healthy             bool                       `json:"healthy"`
	ConsecutiveFailures int                        `json:"consecutive_failures"`
	SlotMode            string                     `json:"slot_mode"`
	VRAMTotalGB         float64                    `json:"vram_total_gb"`
	VRAMUsedGB          float64                    `json:"vram_used_gb"`
	GPUUtilRatio        float64                    `json:"gpu_util_ratio"`
	RTTMs               float64                    `json:"rtt_ms"`
	RTTSource           string                     `json:"rtt_source"`
	ProbeMs             float64                    `json:"health_probe_ms"`
	TCPRTTMs            float64                    `json:"tcp_rtt_ms,omitempty"`
	Running             int                        `json:"running"`
	Waiting             int                        `json:"waiting"`
	RealGPU             bool                       `json:"real_gpu"`
	KVObserved          bool                       `json:"kv_observed"`
	KVCacheUsagePerc    float64                    `json:"kv_cache_usage_perc"`
	Ready               bool                       `json:"ready"`
	ServedModels        []string                   `json:"served_models"`
	LastUpdated         time.Time                  `json:"last_updated"`
	LastError           string                     `json:"last_error,omitempty"`
}

// ServesModel 判断后端是否声明提供指定模型。
// ServedModels 为空时保守地视为"支持所有模型"，兼容不上报模型列表的旧版 agent。
func (b BackendState) ServesModel(model string) bool {
	if len(b.ServedModels) == 0 {
		return true
	}
	for _, m := range b.ServedModels {
		if m == model {
			return true
		}
	}
	return false
}

// DiscoveryRegistry 周期性并发探测后端的 /health 与 /metrics 端点，
// 维护健康状态快照并支持被动熔断。mu 保护并发读写的 backends map。
type DiscoveryRegistry struct {
	mu       sync.RWMutex
	backends map[string]*BackendState
	client   *http.Client
	interval time.Duration
}

// NewDiscoveryRegistry 用配置的后端列表创建注册中心，并逐个 Register。
// client 的 1.2s 超时短于探测间隔，避免慢节点累积拖垮整轮探测。
func NewDiscoveryRegistry(endpoints []config.BackendEndpoint, interval time.Duration) *DiscoveryRegistry {
	reg := &DiscoveryRegistry{
		backends: make(map[string]*BackendState, len(endpoints)),
		client:   &http.Client{Timeout: 1200 * time.Millisecond},
		interval: interval,
	}
	for _, ep := range endpoints {
		reg.Register(ep)
	}
	return reg
}

// Register 新增或更新一个后端端点。
// 已存在的节点只覆盖 Endpoint，保留健康状态与遥测，避免动态注册时把在线节点误置为初始状态。
func (r *DiscoveryRegistry) Register(ep config.BackendEndpoint) {
	ep.URL = strings.TrimRight(strings.TrimSpace(ep.URL), "/")
	// 未指定 NodeID 时使用 URL 作为节点标识。
	if ep.NodeID == "" {
		ep.NodeID = ep.URL
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.backends[ep.NodeID]; ok {
		if existing.Endpoint.URL != ep.URL {
			existing.RealGPU, existing.KVObserved = false, false
			existing.RTTSource, existing.RTTMs, existing.ProbeMs, existing.TCPRTTMs = "", 100, 0, 0
		}
		existing.Endpoint = ep
		return
	}
	r.backends[ep.NodeID] = &BackendState{
		Endpoint: ep,
		Healthy:  false,
		SlotMode: "unknown",
		RTTMs:    100,
	}
}

// Start 启动后台轮询，先立即探测一轮，再按 interval 周期执行，直到 ctx 被取消。
func (r *DiscoveryRegistry) Start(ctx context.Context) {
	// 立即探测，避免网关启动后首波请求命中尚未初始化的节点状态。
	r.PollAll(ctx)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.PollAll(ctx)
		}
	}
}

// PollAll 并发探测所有已注册后端，用 WaitGroup 等待整轮完成。
// 并发而非串行：慢节点不会阻塞其他节点的探测与状态更新。
func (r *DiscoveryRegistry) PollAll(ctx context.Context) {
	r.mu.RLock()
	nodes := make([]config.BackendEndpoint, 0, len(r.backends))
	for _, b := range r.backends {
		nodes = append(nodes, b.Endpoint)
	}
	r.mu.RUnlock()

	var wg sync.WaitGroup
	for _, ep := range nodes {
		wg.Add(1)
		go func(endpoint config.BackendEndpoint) {
			defer wg.Done()
			r.pollOne(ctx, endpoint)
		}(ep)
	}
	wg.Wait()
}

// Snapshot 返回所有后端状态的深拷贝。
// 尤其要复制 ServedModels 切片：否则调用方与探测协程会共享底层数组，产生数据竞争。
func (r *DiscoveryRegistry) Snapshot() []BackendState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]BackendState, 0, len(r.backends))
	for _, b := range r.backends {
		cp := *b
		cp.Deployments = maps.Clone(b.Deployments)
		cp.ServedModels = append([]string(nil), b.ServedModels...)
		out = append(out, cp)
	}
	return out
}

// MarkUnhealthy 在转发观察到传输错误或 5xx 时立即触发熔断，无需等待下个探测周期。
// 会把节点标记为不健康并更新健康度指标，使后续请求尽快绕开它。
func (r *DiscoveryRegistry) MarkUnhealthy(nodeID, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backends[nodeID]
	if !ok {
		return
	}
	b.Healthy = false
	b.ConsecutiveFailures++
	b.RealGPU, b.KVObserved = false, false
	b.LastError = reason
	b.LastUpdated = time.Now()
	backendHealthyGauge.WithLabelValues(b.Endpoint.NodeID, b.Endpoint.GPUModel, b.Endpoint.Vendor).Set(0)
}

// healthPayload 是节点 agent /health 端点的响应结构。
type healthPayload struct {
	ProxyEnabled bool                       `json:"proxy_enabled"`
	Mode         string                     `json:"mode"`
	Deployments  map[string]ModelDeployment `json:"model_deployments"`
	Status       string                     `json:"status"`
	NodeID       string                     `json:"node_id"`
	SlotMode     string                     `json:"slot_mode"`
	// Ready is the agent's own verdict on "can serve now" (slot online and upstream vLLM ready).
	// /health is liveness and returns 200 regardless, so routability must come from the body.
	// A pointer keeps agents that predate the field routable.
	Ready        *bool    `json:"ready"`
	GPUModel     string   `json:"gpu_model"`
	Vendor       string   `json:"vendor"`
	VRAMTotalGB  float64  `json:"vram_total_gb"`
	SimRTTMs     float64  `json:"sim_rtt_ms"`
	ServedModels []string `json:"served_models"`
}

func (r *DiscoveryRegistry) probe(ctx context.Context, url string, limit int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("build probe: %w", err)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response exceeds %d bytes", limit)
	}
	return data, nil
}

// 上线需要两次探测成功。明确的下线信号不等待指标返回。
func (r *DiscoveryRegistry) observeUnavailable(ep config.BackendEndpoint, h healthPayload) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.backends[ep.NodeID]
	if b == nil || b.Endpoint.URL != ep.URL {
		return
	}
	b.Healthy = false
	b.Ready = h.Ready != nil && *h.Ready
	if h.SlotMode != "" {
		b.SlotMode = h.SlotMode
	}
	b.LastUpdated = time.Now()
	backendHealthyGauge.WithLabelValues(b.Endpoint.NodeID, b.Endpoint.GPUModel, b.Endpoint.Vendor).Set(0)
}

// 远端节点的两次 HTTP 往返可以重叠。返回前必须回收本轮指标请求。
func (r *DiscoveryRegistry) pollOne(ctx context.Context, ep config.BackendEndpoint) {
	ctx, cancel := context.WithCancel(ctx)
	var mBody []byte
	var metricsErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		mBody, metricsErr = r.probe(ctx, ep.URL+"/metrics", 2<<20)
	}()
	defer func() { cancel(); <-done }()
	var tcpUS atomic.Uint32
	target, _ := url.Parse(ep.URL)
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		// 端口转发或代理连接的 TCP_INFO 只覆盖第一跳。仅在直连非回环 IP 时采用。
		peer, ok := info.Conn.RemoteAddr().(*net.TCPAddr)
		if ok && target != nil && !peer.IP.IsLoopback() && peer.IP.Equal(net.ParseIP(target.Hostname())) {
			tcpUS.Store(socketRTT(info.Conn))
		} else {
			tcpUS.Store(0)
		}
	}}
	start := time.Now()
	hBody, err := r.probe(httptrace.WithClientTrace(ctx, trace), ep.URL+"/health", 1<<20)
	probeMs := float64(time.Since(start)) / float64(time.Millisecond)
	if err != nil {
		r.recordFailure(ep, "health "+err.Error())
		return
	}
	var hp healthPayload
	if err := json.Unmarshal(hBody, &hp); err != nil {
		r.recordFailure(ep, "invalid health json: "+err.Error())
		return
	}
	if (hp.SlotMode != "" && hp.SlotMode != "online") || (hp.Ready != nil && !*hp.Ready) {
		r.observeUnavailable(ep, hp)
	}
	<-done
	if metricsErr != nil {
		r.recordFailure(ep, "metrics "+metricsErr.Error())
		return
	}
	parsed := parsePrometheusMetrics(string(mBody))

	// 持锁更新两次探测的结果，避免 Snapshot 读到不同轮次的数据。
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backends[ep.NodeID]
	if !ok || b.Endpoint.URL != ep.URL {
		return
	}
	if hp.GPUModel != "" {
		b.Endpoint.GPUModel = hp.GPUModel
	}
	if hp.Vendor != "" {
		b.Endpoint.Vendor = hp.Vendor
	}
	if hp.SlotMode != "" {
		b.SlotMode = hp.SlotMode
	} else {
		b.SlotMode = "online"
	}
	if hp.VRAMTotalGB > 0 {
		b.VRAMTotalGB = hp.VRAMTotalGB
	}
	if parsed.memTotalBytes > 0 {
		b.VRAMTotalGB = parsed.memTotalBytes / (1024 * 1024 * 1024)
	}
	if parsed.memUsedBytes > 0 {
		b.VRAMUsedGB = parsed.memUsedBytes / (1024 * 1024 * 1024)
	}
	b.GPUUtilRatio = parsed.gpuUtil
	b.ProbeMs, b.TCPRTTMs = probeMs, float64(tcpUS.Load())/1000
	b.updateRTT(hp, parsed.rttMs)
	b.Running = int(parsed.running)
	b.Waiting = int(parsed.waiting)
	b.KVCacheUsagePerc = parsed.kvUsage
	b.KVObserved = hp.ProxyEnabled && parsed.kvObserved
	b.RealGPU = parsed.realGPU && (hp.Mode == "nvidia" || hp.Mode == "metax")
	b.ServedModels = hp.ServedModels
	b.Deployments = hp.Deployments
	// 只有 online 且 ready 为 true 的槽位才可承接在线推理；探测成功即清零连续失败计数。
	ready := hp.Ready == nil || *hp.Ready
	b.Ready = ready
	b.Healthy = (b.SlotMode == "online") && ready
	b.ConsecutiveFailures = 0
	b.LastError = ""
	b.LastUpdated = time.Now()

	val := 0.0
	if b.Healthy {
		val = 1.0
	}
	// 主动探测与被动熔断共用同一 gauge，标签保持一致才能正确覆盖旧值。
	backendHealthyGauge.WithLabelValues(b.Endpoint.NodeID, b.Endpoint.GPUModel, b.Endpoint.Vendor).Set(val)
}

// 调用方持有注册表写锁。只平滑同一来源的实测值，模拟参数即时生效。
func (b *BackendState) updateRTT(h healthPayload, simulated float64) {
	source, sample := "http_health", b.ProbeMs
	if b.TCPRTTMs > 0 {
		source, sample = "tcp_info", b.TCPRTTMs
	}
	if h.Mode == "mock" {
		source, sample = "mock", h.SimRTTMs
		if simulated > 0 {
			sample = simulated
		}
	} else if source == b.RTTSource {
		sample = 0.8*b.RTTMs + 0.2*sample
	}
	b.RTTSource, b.RTTMs = source, sample
}

// recordFailure 记录一次主动探测失败；连续失败达到 2 次才摘流，
// 避免偶发抖动导致健康节点被误踢出候选集。
func (r *DiscoveryRegistry) recordFailure(ep config.BackendEndpoint, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backends[ep.NodeID]
	if !ok || b.Endpoint.URL != ep.URL {
		return
	}
	b.ConsecutiveFailures++
	b.RealGPU, b.KVObserved = false, false
	b.LastError = reason
	b.LastUpdated = time.Now()
	if b.ConsecutiveFailures >= 2 {
		b.Healthy = false
		backendHealthyGauge.WithLabelValues(b.Endpoint.NodeID, b.Endpoint.GPUModel, b.Endpoint.Vendor).Set(0)
	}
}

// scrapedMetrics 汇集从节点 /metrics 文本中提取的打分所需指标。
type scrapedMetrics struct {
	gpuUtil       float64
	memUsedBytes  float64
	memTotalBytes float64
	rttMs         float64
	running       float64
	waiting       float64
	kvUsage       float64
	kvObserved    bool
	realGPU       bool
}

// parsePrometheusMetrics 手工解析 Prometheus 文本格式，只提取已知指标名。
// 不引入完整 parser 是因为这里只需要少量标量；忽略注释行与无法解析的数值。
// vllm 多实例场景下 running 取累加、waiting 与 kvUsage 取最大值，以反映最拥堵实例。
func parsePrometheusMetrics(text string) scrapedMetrics {
	var out scrapedMetrics
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		metricName := fields[0]
		if idx := strings.IndexByte(metricName, '{'); idx != -1 {
			metricName = metricName[:idx]
		}
		// Prometheus 样本值后可带时间戳，标签内也可能有空格。
		value := fields[1]
		if end := strings.LastIndexByte(line, '}'); end >= 0 {
			tail := strings.Fields(line[end+1:])
			if len(tail) == 0 {
				continue
			}
			value = tail[0]
		}
		val, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		switch metricName {
		case "hetero_gpu_sample_real":
			out.realGPU = val == 1
		case "hetero_gpu_util_ratio":
			out.gpuUtil = val
		case "hetero_gpu_mem_used_bytes":
			out.memUsedBytes = val
		case "hetero_gpu_mem_total_bytes":
			out.memTotalBytes = val
		case "hetero_node_rtt_ms":
			out.rttMs = val
		case "vllm:num_requests_running":
			out.running += val
		case "vllm:num_requests_waiting":
			if val > out.waiting {
				out.waiting = val
			}
		// vLLM V1 将 KV 缓存使用率改名为 kv_cache_usage_perc，需同时兼容旧名。
		case "vllm:gpu_cache_usage_perc", "vllm:kv_cache_usage_perc", "vllm_gpu_cache_usage_perc", "vllm_kv_cache_usage_perc":
			if val < 0 || val > 1 {
				continue
			}
			out.kvObserved = true
			if val > out.kvUsage {
				out.kvUsage = val
			}
		}
	}
	return out
}
