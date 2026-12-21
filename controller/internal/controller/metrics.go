package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	onlineSlotsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_online_slots",
		Help: "Online slots managed by Slot-Bridge for a lease (1 = base slot only, 2 = surge slot online).",
	}, []string{"gpu_allocation"})
	// preemptionsGauge mirrors GPUAllocation.status.preemptions. It is derived from persisted status
	// rather than incremented inline, so a reconcile that is retried after a failed status write
	// cannot double-count (observed on the cluster: status=1, counter=2).
	preemptionsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_preemptions",
		Help: "Completed offline-to-online slot preemption transitions, as persisted in GPUAllocation status.",
	}, []string{"gpu_allocation"})
	// driftCorrectionsGauge mirrors GPUAllocation.status.driftCorrections, derived from persisted status.
	driftCorrectionsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_drift_corrections",
		Help: "Times the controller found the agent or gateway out of step with the lease and re-applied the desired state, as persisted in GPUAllocation status.",
	}, []string{"gpu_allocation"})
	switchoverGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_switchover_ms",
		Help: "Duration of the most recent surge-request-to-online transition in milliseconds.",
	}, []string{"gpu_allocation"})
	gatewayReplicasReadyGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_gateway_replicas_ready",
		Help: "Number of ready gateway replicas observed for a GPUAllocation.",
	}, []string{"gpu_allocation"})
	gatewayReplicasRegisteredGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_gateway_replicas_registered",
		Help: "Number of ready gateway replicas that have the GPUAllocation node registered.",
	}, []string{"gpu_allocation"})
	gatewayReplicasRoutableGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_gateway_replicas_routable",
		Help: "Number of ready gateway replicas reporting the GPUAllocation node as routable.",
	}, []string{"gpu_allocation"})
	gatewayConvergenceGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hetero_slot_bridge_gateway_convergence_ms",
		Help: "Duration in milliseconds from surge request until all ready gateway replicas report the slot routable.",
	}, []string{"gpu_allocation"})
)

func init() {
	metrics.Registry.MustRegister(
		onlineSlotsGauge,
		preemptionsGauge,
		driftCorrectionsGauge,
		switchoverGauge,
		gatewayReplicasReadyGauge,
		gatewayReplicasRegisteredGauge,
		gatewayReplicasRoutableGauge,
		gatewayConvergenceGauge,
	)
}
