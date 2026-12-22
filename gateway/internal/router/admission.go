package router

import (
	"github.com/charm/kube-hetero-ai/gateway/internal/timing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// 零值沿用完整探测成功后恢复的策略。试探名额按网关进程和后端实例隔离。
type RecoveryPolicy struct {
	Cooldown      time.Duration
	HalfOpen      bool
	StrictMetrics bool
	MaxMetricsAge time.Duration
}

func (r *DiscoveryRegistry) SetRecoveryPolicy(policy RecoveryPolicy) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.policy = policy
}

var (
	discarded   = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hetero_gateway_stale_update_total", Help: "Discarded updates from stale probes or endpoints."}, []string{"source"})
	transitions = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hetero_gateway_backend_transition_total", Help: "Backend admission changes."}, []string{"node_id", "state"})
	inflight    = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "hetero_gateway_backend_local_inflight", Help: "Unfinished attempts on this gateway."}, []string{"node_id"})
	excluded    = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hetero_gateway_route_excluded_total", Help: "Candidates excluded during selection."}, []string{"reason"})
)

func init() { prometheus.MustRegister(discarded, transitions, inflight, excluded) }

func (b BackendState) Routable() bool {
	return b.Healthy && b.ServingMode == "online" && !b.trialBusy && (!b.CircuitOpen || b.HalfOpen) &&
		(b.metricsDeadline.IsZero() || time.Now().Before(b.metricsDeadline))
}

func (b *BackendState) closeCircuit() {
	b.CircuitOpen, b.HalfOpen = false, false
	b.OpenedAt = time.Time{}
	b.LastError, b.CircuitError = "", ""
}

// 持有注册表写锁。Healthy 是对外兼容字段，只有这里可以更新。
func (b *BackendState) publish() {
	prior := b.Healthy
	b.Healthy = b.ProbeHealthy && b.Ready && !b.LastMetricsAt.IsZero()
	b.Healthy = b.Routable()
	label := "unavailable"
	val := 0.0
	if b.Healthy {
		val = 1
		label = "available"
	}
	ep := b.Endpoint
	if prior != b.Healthy {
		transitions.WithLabelValues(ep.NodeID, label).Inc()
	}
	backendHealthyGauge.WithLabelValues(ep.NodeID, ep.GPUModel, ep.Vendor).Set(val)
	inflight.WithLabelValues(ep.NodeID).Set(float64(b.LocalInflight))
}

func (b *BackendState) clearGauge() {
	ep := b.Endpoint
	backendHealthyGauge.DeleteLabelValues(ep.NodeID, ep.GPUModel, ep.Vendor)
}

// 只在选路和占用名额期间持锁，HTTP、计量和日志均在锁外执行。
func (r *DiscoveryRegistry) SelectAndAcquire(s *Scorer, req RouteRequest) (RouteDecision, error) {
	started := time.Now()
	r.mu.Lock()
	waited := time.Since(started)
	var scored time.Duration
	defer func() {
		r.mu.Unlock()
		timing.LockWait.Observe(waited)
		timing.Score.Observe(scored)
	}()
	eligible := make([]BackendState, 0, len(r.backends))
	var reasons map[string]string
	for _, b := range r.backends {
		if reason := b.exclusion(req.Model); reason != "" {
			excluded.WithLabelValues(reason).Inc()
			if reasons == nil {
				reasons = make(map[string]string)
			}
			reasons[b.Endpoint.NodeID] = reason
			continue
		}
		eligible = append(eligible, b.clone())
	}
	rankStart := time.Now()
	dec, err := s.rank(eligible, req)
	scored = time.Since(rankStart)
	dec.Excluded = reasons
	if err != nil {
		return dec, err
	}
	b := r.backends[dec.Selected.Endpoint.NodeID]
	if !b.Routable() {
		return dec, ErrNoEligibleBackend
	}
	b.acquire()
	return dec, nil
}

func (b *BackendState) acquire() {
	b.LocalInflight++
	if b.HalfOpen {
		b.trialBusy = true
		b.publish()
	} else {
		inflight.WithLabelValues(b.Endpoint.NodeID).Inc()
	}
}

// 编码较大的流式请求时，节点可能已换址或被摘流。半开名额仅对持有者有效。
func (r *DiscoveryRegistry) CanForward(chosen BackendState, model string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	b := r.backends[chosen.Endpoint.NodeID]
	if b == nil || b.EndpointGeneration != chosen.EndpointGeneration || b.Endpoint.URL != chosen.Endpoint.URL || b.circuitEpoch != chosen.circuitEpoch {
		return false
	}
	current := *b
	if chosen.HalfOpen {
		if !current.HalfOpen || !current.trialBusy {
			return false
		}
		current.trialBusy = false
		current.Healthy = current.ProbeHealthy && current.Ready && !current.LastMetricsAt.IsZero()
	}
	return current.exclusion(model) == ""
}

// 备用节点等待首选节点失败期间，地址、模型和接流模式都可能发生变化。
func (r *DiscoveryRegistry) AcquireFallback(candidate BackendState, model string) (BackendState, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.backends[candidate.Endpoint.NodeID]
	if b == nil || b.EndpointGeneration != candidate.EndpointGeneration || b.Endpoint.URL != candidate.Endpoint.URL || b.exclusion(model) != "" {
		return BackendState{}, false
	}
	chosen := b.clone()
	b.acquire()
	return chosen, true
}

// 每次占用对应一次释放。旧实例的结束事件不能扣减新实例在途数。
func (r *DiscoveryRegistry) Release(chosen BackendState, success bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.backends[chosen.Endpoint.NodeID]
	if b == nil || b.EndpointGeneration != chosen.EndpointGeneration {
		return
	}
	b.LocalInflight--
	if chosen.HalfOpen && b.circuitEpoch == chosen.circuitEpoch {
		b.trialBusy = false
		if success && b.HalfOpen {
			b.StateVersion++
			b.closeCircuit()
		}
		b.publish()
	} else {
		inflight.WithLabelValues(b.Endpoint.NodeID).Dec()
	}
}
