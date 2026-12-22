package controller

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
)

var (
	onlineBackendsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_online_backends",
		Help: "Online backends managed by GPUAllocation controller for a lease (1 = base backend only, 2 = surge backend online).",
	}, []string{"gpu_allocation"})
	// preemptionsGauge mirrors GPUAllocation.status.preemptions. It is derived from persisted status
	// rather than incremented inline, so a reconcile that is retried after a failed status write
	// cannot double-count (observed on the cluster: status=1, counter=2).
	preemptionsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_preemptions",
		Help: "Completed offline-to-online backend preemption transitions, as persisted in GPUAllocation status.",
	}, []string{"gpu_allocation"})
	// driftCorrectionsGauge mirrors GPUAllocation.status.driftCorrections, derived from persisted status.
	driftCorrectionsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_drift_corrections",
		Help: "Times the controller found the agent or gateway out of step with the lease and re-applied the desired state, as persisted in GPUAllocation status.",
	}, []string{"gpu_allocation"})
	switchoverGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_switchover_ms",
		Help: "Duration of the most recent surge-request-to-online transition in milliseconds.",
	}, []string{"gpu_allocation"})
	gatewayReplicasReadyGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_gateway_replicas_ready",
		Help: "Number of ready gateway replicas observed for a GPUAllocation.",
	}, []string{"gpu_allocation"})
	gatewayReplicasRegisteredGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_gateway_replicas_registered",
		Help: "Number of ready gateway replicas that have the GPUAllocation node registered.",
	}, []string{"gpu_allocation"})
	gatewayReplicasRoutableGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_gateway_replicas_routable",
		Help: "Number of ready gateway replicas reporting the GPUAllocation node as routable.",
	}, []string{"gpu_allocation"})
	gatewayConvergenceGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_controller_gateway_convergence_ms",
		Help: "Duration in milliseconds from surge request until all ready gateway replicas report the backend routable.",
	}, []string{"gpu_allocation"})
)

func init() {
	metrics.Registry.MustRegister(
		stageDuration,
		onlineBackendsGauge,
		preemptionsGauge,
		driftCorrectionsGauge,
		switchoverGauge,
		gatewayReplicasReadyGauge,
		gatewayReplicasRegisteredGauge,
		gatewayReplicasRoutableGauge,
		gatewayConvergenceGauge,
	)
}

// Call stages include retries as separate samples. Transition stages span reconciles.
var stageDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "hetero_controller_stage_duration_seconds",
	Help:    "Controller wall time by call or persisted transition. Nested stages overlap.",
	Buckets: prometheus.ExponentialBuckets(0.000001, 2, 31),
}, []string{"stage"})

func measureStage(stage string) func() {
	observer := stageDuration.WithLabelValues(stage)
	started := time.Now()
	return func() { observer.Observe(time.Since(started).Seconds()) }
}

// A failed patch can be retried. Only record a transition after the status write succeeds.
func observeTransitions(before, after *heterov1.GPUAllocation) {
	prev, next := before.Status, after.Status
	if next.SurgeRequestedAt == nil {
		return
	}
	if next.Preemptions > prev.Preemptions && next.LastSwitchoverMs >= 0 {
		stageDuration.WithLabelValues("surge_to_online").Observe(float64(next.LastSwitchoverMs) / 1000)
	}
	if prev.ReadyObservedAt == nil && next.ReadyObservedAt != nil && next.LastReadyMs >= 0 {
		gatewayConvergenceGauge.WithLabelValues(after.Name).Set(float64(next.LastReadyMs))
		stageDuration.WithLabelValues("surge_to_ready").Observe(float64(next.LastReadyMs) / 1000)
	}
}
