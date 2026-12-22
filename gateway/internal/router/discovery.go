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
var (
	backendHealthyGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hetero_gateway_backend_healthy",
			Help: "Health status of registered heterogeneous backends (1=healthy, 0=unhealthy).",
		},
		[]string{"node_id", "gpu_model", "vendor"},
	)
	registeredBackendsGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "hetero_gateway_registered_backends",
			Help: "Current number of backend endpoints registered in this gateway replica.",
		},
	)
)

// init 注册后端健康度指标到默认 Prometheus registry。
func init() {
	prometheus.MustRegister(backendHealthyGauge, registeredBackendsGauge)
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

// BackendState 保存单个后端的实时遥测与健康状态。
// Healthy 由主动探测结果与被动熔断共同决定；ConsecutiveFailures 达到阈值后被摘流。
type BackendState struct {
	StateVersion        uint64    `json:"state_version"`
	EndpointGeneration  uint64    `json:"endpoint_generation"`
	ProbeHealthy        bool      `json:"probe_healthy"`
	CircuitOpen         bool      `json:"circuit_open"`
	OpenedAt            time.Time `json:"opened_at,omitempty"`
	HalfOpen            bool      `json:"half_open"`
	trialBusy           bool
	ignoreLocal         bool
	circuitEpoch        uint64
	LocalInflight       int       `json:"local_inflight"`
	LastProbeAt         time.Time `json:"last_probe_at"`
	LastMetricsAt       time.Time `json:"last_metrics_at"`
	metricsDeadline     time.Time
	MetricsValid        bool                       `json:"metrics_valid"`
	LoadObserved        bool                       `json:"load_observed"`
	MetricsError        string                     `json:"metrics_error,omitempty"`
	CircuitError        string                     `json:"circuit_error,omitempty"`
	Deployments         map[string]ModelDeployment `json:"model_deployments,omitempty"`
	Endpoint            config.BackendEndpoint     `json:"endpoint"`
	Healthy             bool                       `json:"healthy"`
	ConsecutiveFailures int                        `json:"consecutive_failures"`
	ServingMode         string                     `json:"serving_mode"`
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
	policy   RecoveryPolicy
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

// 同地址注册保留已验证状态。更换地址时隔离旧请求、探测和所有模型信息。
func (r *DiscoveryRegistry) Register(ep config.BackendEndpoint) config.BackendEndpoint {
	ep.URL = strings.TrimRight(strings.TrimSpace(ep.URL), "/")
	if ep.NodeID == "" {
		ep.NodeID = ep.URL
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	b := &BackendState{Endpoint: ep, ServingMode: "unknown", RTTMs: 100, EndpointGeneration: 1}
	if old := r.backends[ep.NodeID]; old != nil {
		old.clearGauge()
		if old.Endpoint.URL == ep.URL {
			old.Endpoint = ep
			old.publish()
			return ep
		}
		b.EndpointGeneration = old.EndpointGeneration + 1
		b.StateVersion = old.StateVersion + 1
	}
	r.backends[ep.NodeID] = b
	b.publish()
	registeredBackendsGauge.Set(float64(len(r.backends)))
	return ep
}

// Unregister 从注册中心移除指定节点并清理其健康度指标。
func (r *DiscoveryRegistry) Unregister(nodeID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.backends[nodeID]
	if old == nil {
		return false
	}
	old.clearGauge()
	delete(r.backends, nodeID)
	registeredBackendsGauge.Set(float64(len(r.backends)))
	return true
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

func (r *DiscoveryRegistry) PollNode(ctx context.Context, nodeID string) {
	if ctx.Err() != nil {
		return
	}
	r.mu.Lock()
	b := r.backends[nodeID]
	if b == nil {
		r.mu.Unlock()
		return
	}
	b.StateVersion++
	target := probeTarget{b.Endpoint, b.StateVersion}
	r.mu.Unlock()
	r.pollOne(ctx, target)
}

// PollAll 并发探测所有已注册后端，用 WaitGroup 等待整轮完成。
// 并发而非串行：慢节点不会阻塞其他节点的探测与状态更新。
func (r *DiscoveryRegistry) PollAll(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	r.mu.Lock()
	nodes := make([]probeTarget, 0, len(r.backends))
	for _, b := range r.backends {
		b.StateVersion++
		nodes = append(nodes, probeTarget{b.Endpoint, b.StateVersion})
	}
	r.mu.Unlock()

	var wg sync.WaitGroup
	for _, ep := range nodes {
		wg.Add(1)
		go func(endpoint probeTarget) {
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
	return r.snapshotLocked()
}

func (r *DiscoveryRegistry) snapshotLocked() []BackendState {
	out := make([]BackendState, 0, len(r.backends))
	for _, b := range r.backends {
		cp := b.clone()
		out = append(out, cp)
	}
	return out
}

func (b BackendState) clone() BackendState {
	b.Healthy = b.Routable()
	b.Deployments = maps.Clone(b.Deployments)
	b.ServedModels = append([]string(nil), b.ServedModels...)
	return b
}

// 只校验后端实例。推理期间经过多轮健康探测也不能丢掉真实故障。
func (r *DiscoveryRegistry) MarkUnhealthy(nodeID string, generation uint64, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.backends[nodeID]
	if b == nil || b.EndpointGeneration != generation {
		discarded.WithLabelValues("upstream").Inc()
		return
	}
	b.StateVersion++
	b.circuitEpoch++
	b.CircuitOpen, b.HalfOpen, b.trialBusy = true, false, false
	b.OpenedAt = time.Now()
	b.LastUpdated = b.OpenedAt
	b.LastError, b.CircuitError = reason, reason
	b.publish()
}

// healthPayload 是节点 agent /health 端点的响应结构。
type healthPayload struct {
	ProxyEnabled bool                       `json:"proxy_enabled"`
	Mode         string                     `json:"mode"`
	Deployments  map[string]ModelDeployment `json:"model_deployments"`
	Status       string                     `json:"status"`
	NodeID       string                     `json:"node_id"`
	ServingMode  string                     `json:"serving_mode"`
	// Ready is the agent's own verdict on "can serve now" (backend online and upstream vLLM ready).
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

type probeTarget struct {
	config.BackendEndpoint
	version uint64
}

// 调用方须持有 mu 写锁，直到写回完成。版本也能识别地址改回原值的情况。
func (r *DiscoveryRegistry) currentBackend(ep probeTarget) *BackendState {
	b := r.backends[ep.NodeID]
	if b == nil || b.StateVersion != ep.version || b.Endpoint.URL != ep.URL {
		discarded.WithLabelValues("probe").Inc()
		return nil
	}
	return b
}

// 上线需要两次探测成功。明确的下线信号不等待指标返回。
func (r *DiscoveryRegistry) observeUnavailable(ep probeTarget, h healthPayload) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.currentBackend(ep)
	if b == nil {
		return
	}
	b.ProbeHealthy = false
	b.HalfOpen = false
	b.Ready = h.Ready != nil && *h.Ready
	if h.ServingMode != "" {
		b.ServingMode = h.ServingMode
	}
	b.LastUpdated = time.Now()
	b.publish()
}

// 远端节点的两次 HTTP 往返可以重叠。返回前必须回收本轮指标请求。
func (r *DiscoveryRegistry) pollOne(ctx context.Context, ep probeTarget) {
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
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		r.recordFailure(ep, "health "+err.Error())
		return
	}
	var hp healthPayload
	if err := json.Unmarshal(hBody, &hp); err != nil {
		r.recordFailure(ep, "invalid health json: "+err.Error())
		return
	}
	if (hp.ServingMode != "" && hp.ServingMode != "online") || (hp.Ready != nil && !*hp.Ready) {
		r.observeUnavailable(ep, hp)
	}
	<-done
	if ctx.Err() != nil {
		return
	}
	parsed := parsePrometheusMetrics(string(mBody))

	// 持锁更新两次探测的结果，避免 Snapshot 读到不同轮次的数据。
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.currentBackend(ep)
	if b == nil {
		return
	}
	if (hp.GPUModel != "" && hp.GPUModel != b.Endpoint.GPUModel) || (hp.Vendor != "" && hp.Vendor != b.Endpoint.Vendor) {
		b.clearGauge()
	}
	if hp.GPUModel != "" {
		b.Endpoint.GPUModel = hp.GPUModel
	}
	if hp.Vendor != "" {
		b.Endpoint.Vendor = hp.Vendor
	}
	if hp.ServingMode != "" {
		b.ServingMode = hp.ServingMode
	} else {
		b.ServingMode = "online"
	}
	if hp.VRAMTotalGB > 0 {
		b.VRAMTotalGB = hp.VRAMTotalGB
	}
	b.ServedModels = hp.ServedModels
	b.Deployments = hp.Deployments
	b.Ready = hp.Ready == nil || *hp.Ready
	b.ProbeHealthy = true
	b.ConsecutiveFailures = 0
	now := time.Now()
	b.LastProbeAt, b.LastUpdated = now, now
	b.ProbeMs, b.TCPRTTMs = probeMs, float64(tcpUS.Load())/1000
	b.updateRTT(hp, parsed.rttMs)
	b.LoadObserved = parsed.runningObserved && parsed.waitingObserved
	if metricsErr == nil && hp.ProxyEnabled && !b.LoadObserved {
		// 已有负载样本不能被缺失值清零，也不能刷新旧样本的有效期。
		metricsErr = fmt.Errorf("missing engine load sample")
	}
	if metricsErr == nil && r.policy.StrictMetrics && (!b.LoadObserved || !parsed.kvObserved) {
		metricsErr = fmt.Errorf("missing running, waiting or KV sample")
	}
	b.MetricsValid = metricsErr == nil
	b.MetricsError = ""
	if metricsErr != nil {
		b.MetricsError = "metrics " + metricsErr.Error()
		// 仅允许仍在线的节点复用旧样本。离线、换址或摘流后，恢复需要一次完整探测。
		if r.policy.StrictMetrics || !b.Healthy {
			b.metricsDeadline = now
		}
		b.LastError = b.MetricsError
		b.RealGPU, b.KVObserved = false, false
		b.HalfOpen = false
		b.publish()
		return
	}
	b.LastMetricsAt = now
	b.metricsDeadline = time.Time{}
	if r.policy.MaxMetricsAge > 0 {
		b.metricsDeadline = now.Add(r.policy.MaxMetricsAge)
	}
	if parsed.memTotalBytes > 0 {
		b.VRAMTotalGB = parsed.memTotalBytes / (1024 * 1024 * 1024)
	}
	if parsed.memUsedBytes > 0 {
		b.VRAMUsedGB = parsed.memUsedBytes / (1024 * 1024 * 1024)
	}
	b.GPUUtilRatio = parsed.gpuUtil
	b.Running = int(parsed.running)
	b.Waiting = int(parsed.waiting)
	b.KVCacheUsagePerc = parsed.kvUsage
	b.KVObserved = hp.ProxyEnabled && parsed.kvObserved
	b.RealGPU = parsed.realGPU && (hp.Mode == "nvidia" || hp.Mode == "metax")
	b.LastError = b.CircuitError
	if b.CircuitOpen && b.Ready && b.ServingMode == "online" && now.Sub(b.OpenedAt) >= r.policy.Cooldown {
		if r.policy.HalfOpen {
			b.HalfOpen = true
		} else {
			b.closeCircuit()
		}
	}
	b.publish()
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
func (r *DiscoveryRegistry) recordFailure(ep probeTarget, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.currentBackend(ep)
	if b == nil {
		return
	}
	b.ConsecutiveFailures++
	b.RealGPU, b.KVObserved, b.MetricsValid = false, false, false
	b.LoadObserved = false
	b.LastError = reason
	b.LastUpdated = time.Now()
	b.LastProbeAt = b.LastUpdated
	if r.policy.StrictMetrics {
		b.metricsDeadline = b.LastUpdated
	}
	if b.ConsecutiveFailures >= 2 {
		b.ProbeHealthy = false
		b.HalfOpen = false
	}
	b.publish()
}

// scrapedMetrics 汇集从节点 /metrics 文本中提取的打分所需指标。
type scrapedMetrics struct {
	gpuUtil         float64
	memUsedBytes    float64
	memTotalBytes   float64
	rttMs           float64
	running         float64
	runningObserved bool
	waitingObserved bool
	waiting         float64
	kvUsage         float64
	kvObserved      bool
	realGPU         bool
}

// parsePrometheusMetrics 手工解析 Prometheus 文本格式，只提取已知指标名。
// 不引入完整 parser 是因为这里只需要少量标量；忽略注释行与无法解析的数值。
// vllm 多实例场景下 running 取累加、waiting 与 kvUsage 取最大值，以反映最拥堵实例。
func parsePrometheusMetrics(text string) scrapedMetrics {
	var out scrapedMetrics
	var nodeRunning, nodeWaiting, nodeKV *float64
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
		case "hetero_node_requests_running":
			if val >= 0 {
				nodeRunning = &val
			}
		case "hetero_node_requests_waiting":
			if val >= 0 {
				nodeWaiting = &val
			}
		case "hetero_node_kv_cache_usage_ratio":
			if val >= 0 && val <= 1 {
				nodeKV = &val
			}
		case "vllm:num_requests_running", "vllm_num_requests_running":
			if val >= 0 {
				out.runningObserved = true
				out.running += val
			}
		case "vllm:num_requests_waiting", "vllm_num_requests_waiting":
			if val >= 0 {
				out.waitingObserved = true
			}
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
	if nodeRunning != nil {
		out.runningObserved = true
		out.running = *nodeRunning
	}
	if nodeWaiting != nil {
		out.waitingObserved = true
		out.waiting = *nodeWaiting
	}
	if nodeKV != nil {
		out.kvUsage = *nodeKV
		out.kvObserved = true
	}
	return out
}
