package router

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/prometheus/client_golang/prometheus"
)

var backendHealthyGauge = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "hetero_gateway_backend_healthy",
		Help: "Health status of registered heterogeneous backend slots (1=healthy, 0=unhealthy).",
	},
	[]string{"node_id", "gpu_model", "vendor"},
)

func init() {
	prometheus.MustRegister(backendHealthyGauge)
}

// BackendState holds live telemetry and health state for one backend slot.
type BackendState struct {
	Endpoint            config.BackendEndpoint `json:"endpoint"`
	Healthy             bool                   `json:"healthy"`
	ConsecutiveFailures int                    `json:"consecutive_failures"`
	SlotMode            string                 `json:"slot_mode"`
	VRAMTotalGB         float64                `json:"vram_total_gb"`
	VRAMUsedGB          float64                `json:"vram_used_gb"`
	GPUUtilRatio        float64                `json:"gpu_util_ratio"`
	RTTMs               float64                `json:"rtt_ms"`
	Running             int                    `json:"running"`
	Waiting             int                    `json:"waiting"`
	KVCacheUsagePerc    float64                `json:"kv_cache_usage_perc"`
	ServedModels        []string               `json:"served_models"`
	LastUpdated         time.Time              `json:"last_updated"`
	LastError           string                 `json:"last_error,omitempty"`
}

// ServesModel checks whether the backend advertises the requested model.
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

// DiscoveryRegistry periodically polls backend /health and /metrics endpoints.
type DiscoveryRegistry struct {
	mu       sync.RWMutex
	backends map[string]*BackendState
	client   *http.Client
	interval time.Duration
}

// NewDiscoveryRegistry creates a registry initialized with configured backend endpoints.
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

// Register adds or updates a backend endpoint in the registry.
func (r *DiscoveryRegistry) Register(ep config.BackendEndpoint) {
	ep.URL = strings.TrimRight(strings.TrimSpace(ep.URL), "/")
	if ep.NodeID == "" {
		ep.NodeID = ep.URL
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.backends[ep.NodeID]; ok {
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

// Start runs background polling until ctx is canceled.
func (r *DiscoveryRegistry) Start(ctx context.Context) {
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

// PollAll probes all registered backends concurrently.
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

// Snapshot returns a deep copy of all backend states.
func (r *DiscoveryRegistry) Snapshot() []BackendState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]BackendState, 0, len(r.backends))
	for _, b := range r.backends {
		cp := *b
		cp.ServedModels = append([]string(nil), b.ServedModels...)
		out = append(out, cp)
	}
	return out
}

// MarkUnhealthy trips the circuit breaker immediately on passive transport/5xx failures.
func (r *DiscoveryRegistry) MarkUnhealthy(nodeID, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backends[nodeID]
	if !ok {
		return
	}
	b.Healthy = false
	b.ConsecutiveFailures++
	b.LastError = reason
	b.LastUpdated = time.Now()
	backendHealthyGauge.WithLabelValues(b.Endpoint.NodeID, b.Endpoint.GPUModel, b.Endpoint.Vendor).Set(0)
}

type healthPayload struct {
	Status       string   `json:"status"`
	NodeID       string   `json:"node_id"`
	SlotMode     string   `json:"slot_mode"`
	GPUModel     string   `json:"gpu_model"`
	Vendor       string   `json:"vendor"`
	VRAMTotalGB  float64  `json:"vram_total_gb"`
	SimRTTMs     float64  `json:"sim_rtt_ms"`
	ServedModels []string `json:"served_models"`
}

func (r *DiscoveryRegistry) pollOne(ctx context.Context, ep config.BackendEndpoint) {
	hReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ep.URL+"/health", nil)
	hResp, err := r.client.Do(hReq)
	if err != nil {
		r.recordFailure(ep.NodeID, err.Error())
		return
	}
	hBody, _ := io.ReadAll(io.LimitReader(hResp.Body, 1<<20))
	hResp.Body.Close()

	if hResp.StatusCode != http.StatusOK {
		r.recordFailure(ep.NodeID, fmt.Sprintf("health status %d", hResp.StatusCode))
		return
	}

	var hp healthPayload
	if err := json.Unmarshal(hBody, &hp); err != nil {
		r.recordFailure(ep.NodeID, "invalid health json: "+err.Error())
		return
	}

	mReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ep.URL+"/metrics", nil)
	mResp, err := r.client.Do(mReq)
	if err != nil {
		r.recordFailure(ep.NodeID, err.Error())
		return
	}
	mBody, _ := io.ReadAll(io.LimitReader(mResp.Body, 2<<20))
	mResp.Body.Close()

	parsed := parsePrometheusMetrics(string(mBody))

	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backends[ep.NodeID]
	if !ok {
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
	if parsed.rttMs > 0 {
		b.RTTMs = parsed.rttMs
	} else if hp.SimRTTMs > 0 {
		b.RTTMs = hp.SimRTTMs
	}
	b.Running = int(parsed.running)
	b.Waiting = int(parsed.waiting)
	b.KVCacheUsagePerc = parsed.kvUsage
	b.ServedModels = hp.ServedModels
	b.Healthy = (b.SlotMode == "online")
	b.ConsecutiveFailures = 0
	b.LastError = ""
	b.LastUpdated = time.Now()

	val := 0.0
	if b.Healthy {
		val = 1.0
	}
	backendHealthyGauge.WithLabelValues(b.Endpoint.NodeID, b.Endpoint.GPUModel, b.Endpoint.Vendor).Set(val)
}

func (r *DiscoveryRegistry) recordFailure(nodeID, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backends[nodeID]
	if !ok {
		return
	}
	b.ConsecutiveFailures++
	b.LastError = reason
	b.LastUpdated = time.Now()
	if b.ConsecutiveFailures >= 2 {
		b.Healthy = false
		backendHealthyGauge.WithLabelValues(b.Endpoint.NodeID, b.Endpoint.GPUModel, b.Endpoint.Vendor).Set(0)
	}
}

type scrapedMetrics struct {
	gpuUtil       float64
	memUsedBytes  float64
	memTotalBytes float64
	rttMs         float64
	running       float64
	waiting       float64
	kvUsage       float64
}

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
		val, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		switch metricName {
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
		case "vllm:gpu_cache_usage_perc":
			if val > out.kvUsage {
				out.kvUsage = val
			}
		}
	}
	return out
}
