// Package controller implements the Slot-Bridge External Resource Reconciler for GPUAllocation CRDs,
// translating Kueue scheduling decisions (offline Job suspension) into remote slot transitions.
//
// Project-specific terminology mapping:
//   - Slot-0 / Slot-1: application-layer logical capacity slots (no MIG/vGPU hardware partitioning).
//   - Slot-Bridge (GPUAllocation): External Resource Reconciler syncing K8s scheduling with remote node state.
//   - Surge Job: high-priority Preemption Placeholder Job triggering Kueue preemption.
//   - Preempting phase: PendingAdmission stage waiting for Kueue admission and offline Pod termination.
package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/prometheus/client_golang/prometheus"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

const (
	// surgeJobLabel marks the Job the controller creates to claim the slot for online traffic.
	surgeJobLabel = "hetero.ai/workload"
	surgeJobValue = "online-surge"

	// kueueQueueLabel and kueuePriorityClassLabel make Kueue manage the surge Job and rank it
	// above offline workloads (WorkloadPriorityClass online-realtime-high = 1000 vs offline-batch-low = 100).
	kueueQueueLabel         = "kueue.x-k8s.io/queue-name"
	kueuePriorityClassLabel = "kueue.x-k8s.io/priority-class"
	surgePriorityClass      = "online-realtime-high"

	surgeJobSuffix       = "-surge"
	defaultSurgeReplicas = int32(2)
	defaultSurgeImage    = "python:3.10-slim"
	// requeueWhilePreempting is how often we re-check whether Kueue has suspended the offline Jobs.
	requeueWhilePreempting = 500 * time.Millisecond

	// resyncInterval is how often a steady phase reads the agent and gateway back.
	resyncInterval = 10 * time.Second
	// resyncAfterTransition is the first read-back after the slot was switched, close enough to
	// learn when the agent becomes ready without polling the agent hard all the time.
	resyncAfterTransition = 1 * time.Second
	// readinessProbeWindow bounds how long after a surge the agent is polled at the short interval
	// while the engine loads, so a slot that never becomes ready does not stay on a 1s poll.
	readinessProbeWindow = 5 * time.Minute

	// ConditionSurgeReady reports whether the slot is in the state KEDA asked for.
	ConditionSurgeReady = "SurgeReady"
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

// GPUAllocationReconciler reconciles GPUAllocation objects against the KEDA-scaled lease Deployment,
// Kueue-managed offline Jobs and the remote agent/gateway.
type GPUAllocationReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// Remote performs the agent and gateway side effects of a transition.
	Remote remotenode.RemoteNode

	// Now is injectable so switchover timing is deterministic in tests.
	Now func() time.Time

	// Recorder publishes Warning events when a drift is corrected. Nil disables events.
	Recorder record.EventRecorder
}

//+kubebuilder:rbac:groups=hetero.ai,resources=gpuallocations,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=hetero.ai,resources=gpuallocations/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=hetero.ai,resources=gpuallocations/finalizers,verbs=update;patch
//+kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch
//+kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads,verbs=get;list;watch;delete
//+kubebuilder:rbac:groups=discovery.k8s.io,resources=endpointslices,verbs=get;list;watch
//+kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;delete
//+kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile drives one GPUAllocation towards the state requested by the lease Deployment's replica count.
//
// Online surge: KEDA scales the lease Deployment to surgeReplicas -> the controller creates a
// suspended, high-priority surge Job carrying the Kueue queue/priority labels -> Kueue admits it
// by preempting the lower-priority offline workload, which flips the offline Job's spec.suspend ->
// once every offline Job is suspended and its pods have exited the controller switches the remote
// agent to online and registers the slot in the gateway. Releasing the surge deletes the surge
// Job and its Workload; Kueue then re-admits the offline workload on its own.
func (r *GPUAllocationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var lease heterov1.GPUAllocation
	if err := r.Get(ctx, req.NamespacedName, &lease); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if lease.DeletionTimestamp != nil {
		if controllerutil.ContainsFinalizer(&lease, cleanupFinalizer) {
			orig := lease.DeepCopy()
			if err := r.endSurge(ctx, &lease); err != nil {
				recordDrainStatus(&lease, err)
				if patchErr := r.Status().Patch(ctx, &lease, client.MergeFrom(orig)); patchErr != nil {
					return ctrl.Result{}, patchErr
				}
				if errors.Is(err, errDraining) {
					return ctrl.Result{RequeueAfter: requeueWhilePreempting}, nil
				}
				return ctrl.Result{}, err
			}
			controllerutil.RemoveFinalizer(&lease, cleanupFinalizer)
			return ctrl.Result{}, r.Update(ctx, &lease)
		}
		return ctrl.Result{}, nil
	}
	if controllerutil.AddFinalizer(&lease, cleanupFinalizer) {
		if err := r.Update(ctx, &lease); err != nil {
			return ctrl.Result{}, err
		}
	}
	// Snapshot before mutating status so the write-back is a merge patch of only what changed.
	// A patch does not carry resourceVersion, so it cannot hit optimistic-lock conflicts when the
	// cached object is slightly stale (observed once at startup with two replicas).
	orig := lease.DeepCopy()

	surge, err := r.surgeRequested(ctx, &lease)
	if err != nil {
		return ctrl.Result{}, err
	}

	phase := lease.Status.Phase
	if phase == "" {
		// First reconcile: normalise an unset phase so the steady-state branch persists it.
		phase = heterov1.AllocationPhaseOffline
		lease.Status.Phase = phase
	}

	var res ctrl.Result
	var cond metav1.Condition
	// A steady phase is verified against the agent and gateway (read back, corrected if they
	// drifted). Right after a switch the first read-back follows quickly; afterwards on a resync.
	interval := resyncInterval
	switch {
	case surge && phase == heterov1.AllocationPhaseOffline:
		res, cond, err = r.beginSurge(ctx, &lease)

	case surge && phase == heterov1.AllocationPhaseDraining:
		// 缩容撤销时重新检查准入和离线 Pod，不能直接恢复接流。
		res, cond, err = r.beginSurge(ctx, &lease)

	case surge && phase == heterov1.AllocationPhasePreempting:
		res, cond, err = r.completeSurge(ctx, &lease)

	case surge && phase == heterov1.AllocationPhaseOnline:
		var admitted bool
		admitted, err = r.admitted(ctx, &lease)
		if err == nil && !admitted {
			err = r.Remote.SetSlotMode(ctx, lease.Spec.Node.AgentURL, remotenode.ModeOffline)
			cond = newCondition(metav1.ConditionFalse, "AdmissionLost", "stop routing until Kueue admits the current job")
			if err == nil {
				lease.Status.Phase = heterov1.AllocationPhasePreempting
				lease.Status.ReadyObservedAt = nil
				err = r.ensureSurgeJob(ctx, &lease)
			}
			res.RequeueAfter = requeueWhilePreempting
			break
		}
		if err == nil {
			if r.probingReadiness(orig) {
				interval = resyncAfterTransition
			}
			res, cond, err = r.reconcileSteady(ctx, &lease, remotenode.ModeOnline, interval)
		}

	case !surge && (phase == heterov1.AllocationPhaseOnline || phase == heterov1.AllocationPhasePreempting || phase == heterov1.AllocationPhaseDraining):
		err = r.endSurge(ctx, &lease)
		if errors.Is(err, errDraining) {
			err = nil
			cond = drainCondition(errDraining)
			res.RequeueAfter = requeueWhilePreempting
			break
		}
		if err == nil {
			res, cond, err = r.reconcileSteady(ctx, &lease, remotenode.ModeOffline, resyncAfterTransition)
		}

	default:
		res, cond, err = r.reconcileSteady(ctx, &lease, remotenode.ModeOffline, interval)
	}

	lease.Status.ObservedGeneration = lease.Generation
	if err != nil && (cond.Type == "" || cond.Status == metav1.ConditionTrue) {
		cond = newCondition(metav1.ConditionFalse, "ReconcileFailed", err.Error())
	}
	cond.ObservedGeneration = lease.Generation
	meta.SetStatusCondition(&lease.Status.Conditions, cond)
	if statusErr := r.Status().Patch(ctx, &lease, client.MergeFrom(orig)); statusErr != nil {
		logger.Error(statusErr, "failed to patch GPUAllocation status")
		if err == nil {
			err = statusErr
		}
	} else {
		// Export only what has been persisted, so metrics can never run ahead of status.
		if lease.Status.Phase == heterov1.AllocationPhaseOnline && cond.Status == metav1.ConditionTrue {
			onlineSlotsGauge.WithLabelValues(lease.Name).Set(2)
		} else {
			onlineSlotsGauge.WithLabelValues(lease.Name).Set(1)
		}

		preemptionsGauge.WithLabelValues(lease.Name).Set(float64(lease.Status.Preemptions))
		driftCorrectionsGauge.WithLabelValues(lease.Name).Set(float64(lease.Status.DriftCorrections))
		switchoverGauge.WithLabelValues(lease.Name).Set(float64(lease.Status.LastSwitchoverMs))
	}
	if err != nil {
		logger.Error(err, "reconcile failed", "phase", phase, "surge", surge)
		res = ctrl.Result{} // a non-nil error already requeues with backoff; don't also ask for RequeueAfter
	}
	return res, err
}

// surgeRequested reads the lease Deployment and reports whether online surge is wanted.
func (r *GPUAllocationReconciler) surgeRequested(ctx context.Context, lease *heterov1.GPUAllocation) (bool, error) {
	var dep appsv1.Deployment
	if err := r.Get(ctx, types.NamespacedName{Namespace: lease.Namespace, Name: lease.Spec.LeaseDeployment}, &dep); err != nil {
		return false, fmt.Errorf("get lease deployment %s: %w", lease.Spec.LeaseDeployment, err)
	}
	threshold := lease.Spec.SurgeReplicas
	if threshold == 0 {
		threshold = defaultSurgeReplicas
	}
	replicas := int32(1)
	if dep.Spec.Replicas != nil {
		replicas = *dep.Spec.Replicas
	}
	return replicas >= threshold, nil
}

// beginSurge creates the high-priority surge Job so Kueue preempts offline workloads, then moves to Preempting.
func (r *GPUAllocationReconciler) beginSurge(ctx context.Context, lease *heterov1.GPUAllocation) (ctrl.Result, metav1.Condition, error) {
	if err := r.ensureSurgeJob(ctx, lease); err != nil {
		return ctrl.Result{}, metav1.Condition{}, err
	}
	now := metav1.NewTime(r.now())
	lease.Status.SurgeRequestedAt = &now
	lease.Status.LastReadyMs = 0
	lease.Status.ReadyObservedAt = nil
	lease.Status.Phase = heterov1.AllocationPhasePreempting
	return ctrl.Result{RequeueAfter: requeueWhilePreempting},
		newCondition(metav1.ConditionFalse, "Preempting", "surge Job submitted; waiting for Kueue to suspend offline workloads"),
		nil
}

// completeSurge promotes Preempting to Online once every offline Job is suspended by Kueue and no
// offline pod holds the slot any more.
func (r *GPUAllocationReconciler) completeSurge(ctx context.Context, lease *heterov1.GPUAllocation) (ctrl.Result, metav1.Condition, error) {
	if err := r.ensureSurgeJob(ctx, lease); err != nil {
		return ctrl.Result{}, metav1.Condition{}, err
	}
	pending, suspended, err := r.offlineJobStates(ctx, lease)
	if err != nil {
		return ctrl.Result{}, metav1.Condition{}, err
	}
	lease.Status.OfflineJobsSuspended = suspended
	lease.Status.OfflinePodsActive = 0
	if len(pending) > 0 {
		return ctrl.Result{RequeueAfter: requeueWhilePreempting},
			newCondition(metav1.ConditionFalse, "Preempting", "waiting for Kueue to suspend "+strings.Join(pending, ",")),
			nil
	}

	// Kueue suspends a Job before its pod is gone: the Job controller deletes the pod afterwards
	// and it stays Running until it exits. On a real GPU that window is two tenants on one card
	// (the batch process still holds memory while the online engine loads), so wait for the pods.
	active, err := r.offlinePodsActive(ctx, lease)
	if err != nil {
		return ctrl.Result{}, metav1.Condition{}, err
	}
	lease.Status.OfflinePodsActive = active
	if active > 0 {
		return ctrl.Result{RequeueAfter: requeueWhilePreempting},
			newCondition(metav1.ConditionFalse, "Preempting", fmt.Sprintf("waiting for %d offline pod(s) to exit the slot", active)),
			nil
	}

	admitted, err := r.admitted(ctx, lease)
	if err != nil {
		return ctrl.Result{}, newCondition(metav1.ConditionFalse, "AdmissionCheckFailed", err.Error()), err
	}
	if !admitted {
		// 上一次切换可能在远端成功后写回失败。
		observed, readErr := r.Remote.GetSlotState(ctx, lease.Spec.Node.AgentURL)
		if readErr == nil && observed.SlotMode == remotenode.ModeOnline {
			readErr = r.Remote.SetSlotMode(ctx, lease.Spec.Node.AgentURL, remotenode.ModeOffline)
		}
		return ctrl.Result{RequeueAfter: requeueWhilePreempting}, newCondition(metav1.ConditionFalse, "PendingAdmission", "waiting for the current Kueue Workload"), readErr
	}
	if err := r.Remote.SetSlotMode(ctx, lease.Spec.Node.AgentURL, remotenode.ModeOnline); err != nil {
		return ctrl.Result{}, newCondition(metav1.ConditionFalse, "AgentCallFailed", err.Error()), fmt.Errorf("enable slot online: %w", err)
	}
	targets, _, err := r.gatewayTargets(ctx, lease)
	if err != nil {
		return ctrl.Result{}, newCondition(metav1.ConditionFalse, "GatewayDiscoveryFailed", err.Error()), err
	}
	if len(targets) == 0 {
		gatewayReplicasReadyGauge.WithLabelValues(lease.Name).Set(0)
		gatewayReplicasRegisteredGauge.WithLabelValues(lease.Name).Set(0)
		gatewayReplicasRoutableGauge.WithLabelValues(lease.Name).Set(0)
		return ctrl.Result{RequeueAfter: requeueWhilePreempting}, newCondition(metav1.ConditionFalse, "GatewayNotReady", "no ready gateway replicas"), nil
	}
	if err := r.registerAcrossGateways(ctx, targets, lease.Spec.Node.Registration); err != nil {
		return ctrl.Result{}, newCondition(metav1.ConditionFalse, "GatewayCallFailed", err.Error()), fmt.Errorf("register slot in gateway: %w", err)
	}

	lease.Status.Preemptions++
	// 旧状态可能缺少开始时间，不能沿用上一次扩容的耗时。
	lease.Status.LastSwitchoverMs = 0
	if start := lease.Status.SurgeRequestedAt; start != nil {
		lease.Status.LastSwitchoverMs = r.now().Sub(start.Time).Milliseconds()
	}
	lease.Status.Phase = heterov1.AllocationPhaseOnline
	// Nothing in the cluster changes when the engine finishes loading, so the first read-back
	// that records lastReadyMs has to be scheduled by us.
	return ctrl.Result{RequeueAfter: resyncAfterTransition}, newCondition(metav1.ConditionFalse, "Verifying", "waiting for Agent and Gateway read-back"), nil
}

// enforceOfflineInvariants removes what must not exist while the slot is offline: the surge
// Workload and the surge pod(s). endSurge deletes the Job, then the Workload, then patches status;
// a crash between those steps (observed on the cluster: an admitted surge Workload outlived its
// Job and kept the quota, the offline Job stayed suspended) leaves an object no later transition
// looks at, because the lease is already Offline. The resync is what catches it.
//
// The Workload is matched by Kueue's naming scheme (job-<jobname>-<hash>): the Job is gone, so
// there is no UID to match on.
func (r *GPUAllocationReconciler) enforceOfflineInvariants(ctx context.Context, lease *heterov1.GPUAllocation) (int, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(lease.Namespace), client.MatchingLabels{surgeJobLabel: surgeJobValue}); err != nil {
		return 0, fmt.Errorf("list surge pods: %w", err)
	}
	// 先列出对象，再检查 Job 是否重建。删除时携带 UID，防止误删名称复用的对象。
	n, err := r.listAndDeleteSurgeWorkloads(ctx, lease, "")
	if err != nil {
		return 0, err
	}
	if len(pods.Items) == 0 {
		return n, nil
	}
	exists, err := r.surgeJobExists(ctx, lease)
	if err != nil || exists {
		return n, err
	}
	for i := range pods.Items {
		// Already being deleted: the kubelet is still stopping it. It is on the way out, so it is
		// neither deleted again nor counted again on the next resync.
		if pods.Items[i].DeletionTimestamp != nil {
			continue
		}
		pod := &pods.Items[i]
		if owner := metav1.GetControllerOf(pod); owner != nil {
			if owner.Kind != "Job" || owner.Name != surgeJobName(lease) {
				continue
			}
		} else if !strings.HasPrefix(pod.Name, surgeJobName(lease)+"-") {
			continue
		}
		if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil && !apierrors.IsNotFound(err) {
			return 0, fmt.Errorf("delete surge pod %s: %w", pods.Items[i].Name, err)
		}
		n++
	}
	return n, nil
}

func (r *GPUAllocationReconciler) surgeJobExists(ctx context.Context, lease *heterov1.GPUAllocation) (bool, error) {
	var job batchv1.Job
	err := r.Get(ctx, client.ObjectKey{Namespace: lease.Namespace, Name: surgeJobName(lease)}, &job)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check surge job before cleanup: %w", err)
	}
	return true, nil
}

// probingReadiness reports whether the lease should be read back at the short interval: right
// after the switch to online, and for as long as the slot is online without its engine having
// been seen ready. Bounded by readinessProbeWindow so a slot that never becomes ready falls back
// to the normal resync.
func (r *GPUAllocationReconciler) probingReadiness(lease *heterov1.GPUAllocation) bool {
	if lease.Status.Phase == heterov1.AllocationPhaseOnline && lease.Status.ReadyObservedAt != nil {
		return false
	}
	if lease.Status.SurgeRequestedAt == nil {
		return false
	}
	age := r.now().Sub(lease.Status.SurgeRequestedAt.Time)
	return age >= 0 && age < readinessProbeWindow
}

// reconcileSteady closes the loop in a phase that is meant to hold. The controller only ever
// pushes a switch; slot_mode lives in the agent's memory, and the gateway routing table in the
// gateway's, so either can lose it (agent restart, gateway restart) or have it changed underneath
// the lease. Read both back and re-apply what the lease says when they disagree.
//
// An unreachable agent is reported, not treated as drift: there is nothing to compare against,
// and the next resync looks again.
func (r *GPUAllocationReconciler) reconcileSteady(ctx context.Context, lease *heterov1.GPUAllocation, want string, resync time.Duration) (ctrl.Result, metav1.Condition, error) {
	res := ctrl.Result{RequeueAfter: resync}
	steadyReason, steadyMsg := "Offline", "no surge requested"
	if want == remotenode.ModeOnline {
		steadyReason, steadyMsg = "Online", "surge slot is registered in the gateway"
	}

	// Only a read-back that disagrees with the lease is drift (see the driftCorrections field
	// description). Removing surge objects whose Job was deleted with Background propagation is
	// normal cascade cleanup: they can still be visible on the resync right after a release, and
	// counting them made a clean preempt/release cycle look like a correction. Cleanup stays
	// observable via its own event and condition, but never increments driftCorrections.
	var cleanupNotes []string
	var corrected []string
	if want == remotenode.ModeOffline {
		n, err := r.enforceOfflineInvariants(ctx, lease)
		if err != nil {
			return res, newCondition(metav1.ConditionFalse, "CleanupFailed", err.Error()), err
		}
		if n > 0 {
			cleanupNotes = append(cleanupNotes, fmt.Sprintf("removed %d surge object(s) left behind while the slot is offline", n))
		}
	}

	observed, err := r.Remote.GetSlotState(ctx, lease.Spec.Node.AgentURL)
	if err != nil {
		return res, newCondition(metav1.ConditionFalse, "AgentUnreachable", err.Error()), nil
	}
	lease.Status.ObservedSlotMode = observed.SlotMode
	ready := observed.Ready
	lease.Status.AgentReady = &ready

	if observed.SlotMode != want {
		if err := r.Remote.SetSlotMode(ctx, lease.Spec.Node.AgentURL, want); err != nil {
			return res, newCondition(metav1.ConditionFalse, "AgentCallFailed", err.Error()), fmt.Errorf("re-apply slot mode %s: %w", want, err)
		}
		corrected = append(corrected, fmt.Sprintf("agent reported slot_mode=%s, re-applied %s", observed.SlotMode, want))
	}
	if want == remotenode.ModeOnline {
		targets, _, err := r.gatewayTargets(ctx, lease)
		if err != nil {
			return res, newCondition(metav1.ConditionFalse, "GatewayDiscoveryFailed", err.Error()), err
		}
		if len(targets) == 0 {
			gatewayReplicasReadyGauge.WithLabelValues(lease.Name).Set(0)
			gatewayReplicasRegisteredGauge.WithLabelValues(lease.Name).Set(0)
			gatewayReplicasRoutableGauge.WithLabelValues(lease.Name).Set(0)
			return res, newCondition(metav1.ConditionFalse, "GatewayNotReady", "no ready gateway replicas"), nil
		}
		summary := r.inspectGateways(ctx, targets, lease.Spec.Node.Registration)
		gatewayReplicasReadyGauge.WithLabelValues(lease.Name).Set(float64(summary.ready))
		gatewayReplicasRegisteredGauge.WithLabelValues(lease.Name).Set(float64(summary.registered))
		gatewayReplicasRoutableGauge.WithLabelValues(lease.Name).Set(float64(summary.routable))
		if summary.firstErr != nil {
			return res, newCondition(metav1.ConditionFalse, "GatewayCallFailed", summary.firstErr.Error()), fmt.Errorf("read gateway routing table: %w", summary.firstErr)
		}
		if len(summary.missing) > 0 {
			if err := r.registerAcrossGateways(ctx, summary.missing, lease.Spec.Node.Registration); err != nil {
				return res, newCondition(metav1.ConditionFalse, "GatewayCallFailed", err.Error()), fmt.Errorf("re-register slot in gateway: %w", err)
			}
			if len(targets) == 1 {
				corrected = append(corrected, "slot was missing from the gateway routing table, registered again")
			} else {
				corrected = append(corrected, fmt.Sprintf("slot was missing from %d/%d gateway replica(s), registered again", len(summary.missing), len(targets)))
			}
		}
		if len(corrected) == 0 && (!observed.Ready || summary.routable < summary.ready) {
			reason := "GatewayNotRoutable"
			msg := fmt.Sprintf("waiting for serving capacity (%d/%d gateway replicas routable)", summary.routable, summary.ready)
			if !observed.Ready {
				reason = "AgentNotReady"
				msg = "waiting for serving capacity"
			}
			return res, newCondition(metav1.ConditionFalse, reason, msg), nil
		}
		if len(corrected) == 0 && observed.Ready && summary.routable == summary.ready && lease.Status.ReadyObservedAt == nil {
			now := metav1.NewTime(r.now())
			lease.Status.ReadyObservedAt = &now
			lease.Status.LastReadyMs = 0
			if start := lease.Status.SurgeRequestedAt; start != nil {
				lease.Status.LastReadyMs = now.Sub(start.Time).Milliseconds()
			}
			gatewayConvergenceGauge.WithLabelValues(lease.Name).Set(float64(lease.Status.LastReadyMs))
		}
	} else {
		gatewayReplicasRoutableGauge.WithLabelValues(lease.Name).Set(0)
	}

	if len(cleanupNotes) > 0 && r.Recorder != nil {
		r.Recorder.Event(lease, corev1.EventTypeNormal, "SurgeObjectsCleaned", strings.Join(cleanupNotes, "; "))
	}
	if len(corrected) == 0 {
		if len(cleanupNotes) > 0 {
			return res, newCondition(metav1.ConditionTrue, "CleanedUp", strings.Join(cleanupNotes, "; ")), nil
		}
		return res, newCondition(metav1.ConditionTrue, steadyReason, steadyMsg), nil
	}
	lease.Status.DriftCorrections++
	msg := strings.Join(corrected, "; ")
	if r.Recorder != nil {
		r.Recorder.Event(lease, corev1.EventTypeWarning, "SlotDriftCorrected", msg)
	}
	return res, newCondition(metav1.ConditionFalse, "DriftCorrected", msg), nil
}

// Kueue Workload access is done unstructured so the controller does not need the kueue module.
var (
	kueueWorkloadGVK     = schema.GroupVersionKind{Group: "kueue.x-k8s.io", Version: "v1beta1", Kind: "Workload"}
	kueueWorkloadListGVK = schema.GroupVersionKind{Group: "kueue.x-k8s.io", Version: "v1beta1", Kind: "WorkloadList"}

	// kueueJobUIDLabel is stamped by Kueue on every Workload it creates for a Job.
	kueueJobUIDLabel = "kueue.x-k8s.io/job-uid"
)

func drainCondition(err error) metav1.Condition {
	if errors.Is(err, errDraining) {
		return newCondition(metav1.ConditionFalse, "Draining", "waiting for Agent to confirm zero in-flight requests")
	}
	return newCondition(metav1.ConditionFalse, "DrainFailed", err.Error())
}

func recordDrainStatus(lease *heterov1.GPUAllocation, err error) {
	cond := drainCondition(err)
	cond.ObservedGeneration = lease.Generation
	meta.SetStatusCondition(&lease.Status.Conditions, cond)
}

// endSurge drains the slot and withdraws the surge so Kueue can re-admit offline workloads.
func (r *GPUAllocationReconciler) endSurge(ctx context.Context, lease *heterov1.GPUAllocation) error {
	if err := r.Remote.SetSlotMode(ctx, lease.Spec.Node.AgentURL, remotenode.ModeOffline); err != nil {
		return fmt.Errorf("drain slot offline: %w", err)
	}
	lease.Status.Phase = heterov1.AllocationPhaseDraining
	lease.Status.AgentReady = nil
	lease.Status.ObservedSlotMode = ""
	state, err := r.Remote.GetSlotState(ctx, lease.Spec.Node.AgentURL)
	if err != nil {
		return err
	}
	lease.Status.ObservedSlotMode = state.SlotMode
	lease.Status.AgentReady = &state.Ready
	if state.SlotMode != remotenode.ModeOffline || state.Ready || state.Inflight == nil || *state.Inflight != 0 {
		return errDraining
	}
	if err := r.deleteSurge(ctx, lease); err != nil {
		return err
	}
	lease.Status.SurgeJobName = ""
	lease.Status.SurgeJobUID = ""
	lease.Status.OfflineJobsSuspended = nil
	lease.Status.OfflinePodsActive = 0
	lease.Status.Phase = heterov1.AllocationPhaseOffline
	return nil
}

// deleteSurge removes the surge Job together with its lease-holder pod, and its Kueue Workload.
//
// Kueue does not set an ownerReference on the Workload of a Job that is already owned by
// another controller (this GPUAllocation), so deleting the Job alone leaves an admitted Workload
// holding the slot quota and the offline workload is never re-admitted. Observed on the
// cluster: offline Job stayed suspended for minutes after the surge Job was gone.
// The Job is deleted first so Kueue's job controller does not recreate the Workload in between.
//
// The propagation policy must be explicit: an API-side delete that omits it (kubectl's default
// differs) preserves child pods on Kubernetes >= 1.30. Observed on the cluster: the surge pod kept
// Running after its Job was deleted and held one hetero.ai/elastic-gpu of node capacity.
func (r *GPUAllocationReconciler) deleteSurge(ctx context.Context, lease *heterov1.GPUAllocation) error {
	name := surgeJobName(lease)
	var job batchv1.Job
	jobUID := lease.Status.SurgeJobUID
	err := r.Get(ctx, types.NamespacedName{Namespace: lease.Namespace, Name: name}, &job)
	switch {
	case err == nil:
		// 上次删除后状态写回可能失败。重试只能清理旧 UID 对应的 Workload。
		if jobUID != "" && jobUID != string(job.UID) {
			break
		}
		if !metav1.IsControlledBy(&job, lease) {
			return fmt.Errorf("refusing to delete Job %s owned by another controller", job.Name)
		}
		jobUID = string(job.UID)
		if err := r.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground), client.Preconditions{UID: &job.UID}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete surge job: %w", err)
		}
	case apierrors.IsNotFound(err):
		// 旧版状态没有 Job UID，只有在同名 Job 不存在时才按名称清理。
	default:
		return fmt.Errorf("get surge job: %w", err)
	}
	return r.deleteSurgeWorkloads(ctx, lease, jobUID)
}

// deleteSurgeWorkloads deletes the Workload(s) belonging to the surge Job, by job-uid label when
// the UID is known, otherwise by Kueue's "job-<jobname>-<hash>" naming scheme.
//
// Ownership is re-checked on every item before deletion (defence in depth): the label selector only
// narrows the list, and deletion must never depend on it alone, because the offline Workload that
// shares the namespace is the one object here that has to survive.
func (r *GPUAllocationReconciler) deleteSurgeWorkloads(ctx context.Context, lease *heterov1.GPUAllocation, jobUID string) error {
	_, err := r.listAndDeleteSurgeWorkloads(ctx, lease, jobUID)
	return err
}

// listAndDeleteSurgeWorkloads does the work of deleteSurgeWorkloads and returns how many it removed.
func (r *GPUAllocationReconciler) listAndDeleteSurgeWorkloads(ctx context.Context, lease *heterov1.GPUAllocation, jobUID string) (int, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kueueWorkloadListGVK)
	opts := []client.ListOption{client.InNamespace(lease.Namespace)}
	if jobUID != "" {
		opts = append(opts, client.MatchingLabels{kueueJobUIDLabel: jobUID})
	}
	if err := r.List(ctx, list, opts...); err != nil {
		return 0, fmt.Errorf("list surge workloads: %w", err)
	}
	if jobUID == "" && len(list.Items) > 0 {
		exists, err := r.surgeJobExists(ctx, lease)
		if err != nil || exists {
			return 0, err
		}
	}
	prefix := "job-" + surgeJobName(lease) + "-"
	removed := 0
	for i := range list.Items {
		wl := &list.Items[i]
		if jobUID != "" {
			if wl.GetLabels()[kueueJobUIDLabel] != jobUID {
				continue
			}
		} else if !strings.HasPrefix(wl.GetName(), prefix) {
			continue
		}
		wl.SetGroupVersionKind(kueueWorkloadGVK)
		uid := wl.GetUID()
		if err := r.Delete(ctx, wl, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return removed, fmt.Errorf("delete surge workload %s: %w", wl.GetName(), err)
		}
		removed++
	}
	return removed, nil
}

// ensureSurgeJob creates the surge Job if it does not exist yet.
func (r *GPUAllocationReconciler) ensureSurgeJob(ctx context.Context, lease *heterov1.GPUAllocation) error {
	var existing batchv1.Job
	err := r.Get(ctx, types.NamespacedName{Namespace: lease.Namespace, Name: surgeJobName(lease)}, &existing)
	if err == nil {
		if !metav1.IsControlledBy(&existing, lease) {
			return fmt.Errorf("Job %s is not owned by GPUAllocation %s", existing.Name, lease.Name)
		}
		lease.Status.SurgeJobName = existing.Name
		lease.Status.SurgeJobUID = string(existing.UID)
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get surge job: %w", err)
	}
	job := r.surgeJob(lease)
	if err := controllerutil.SetControllerReference(lease, job, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, job); err != nil {
		return fmt.Errorf("create surge job: %w", err)
	}
	lease.Status.SurgeJobName = job.Name
	lease.Status.SurgeJobUID = string(job.UID)
	return nil
}

// Pod counters can be nonzero between retries or while a parallel Job is unfinished.
func jobFinished(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
			return true
		}
	}
	return false
}

func (r *GPUAllocationReconciler) offlineJobStates(ctx context.Context, lease *heterov1.GPUAllocation) (pending, suspended []string, err error) {
	key, value, _ := strings.Cut(lease.Spec.OfflineJobLabel, "=")
	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, client.InNamespace(lease.Namespace), client.MatchingLabels{key: value}); err != nil {
		return nil, nil, fmt.Errorf("list offline jobs: %w", err)
	}
	for _, j := range jobs.Items {
		if jobFinished(&j) {
			continue
		}
		if j.Spec.Suspend != nil && *j.Spec.Suspend {
			suspended = append(suspended, j.Name)
			continue
		}
		pending = append(pending, j.Name)
	}
	return pending, suspended, nil
}

// offlinePodsActive counts offline pods that have not terminated yet. A pod counts from Pending
// through terminated: one with a deletionTimestamp is still on the node, still holding the slot,
// until the kubelet confirms it is gone.
func (r *GPUAllocationReconciler) offlinePodsActive(ctx context.Context, lease *heterov1.GPUAllocation) (int, error) {
	key, value, _ := strings.Cut(lease.Spec.OfflineJobLabel, "=")
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(lease.Namespace), client.MatchingLabels{key: value}); err != nil {
		return 0, fmt.Errorf("list offline pods: %w", err)
	}
	active := 0
	for i := range pods.Items {
		switch pods.Items[i].Status.Phase {
		case corev1.PodSucceeded, corev1.PodFailed:
		default:
			active++
		}
	}
	return active, nil
}

// surgeJob builds the high-priority, Kueue-managed placeholder Job that contends for the slot.
func (r *GPUAllocationReconciler) surgeJob(lease *heterov1.GPUAllocation) *batchv1.Job {
	image := lease.Spec.SurgeJob.Image
	if image == "" {
		image = defaultSurgeImage
	}
	suspend := true // Kueue flips suspend=false once it admits the workload (after preempting offline).
	backoff := int32(0)
	labels := map[string]string{
		surgeJobLabel:                  surgeJobValue,
		"app.kubernetes.io/part-of":    "kube-hetero-ai",
		"app.kubernetes.io/component":  "slot-surge-lease",
		"app.kubernetes.io/managed-by": "slot-bridge-controller",
		kueueQueueLabel:                lease.Spec.QueueName,
		kueuePriorityClassLabel:        surgePriorityClass,
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      surgeJobName(lease),
			Namespace: lease.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			Suspend:      &suspend,
			BackoffLimit: &backoff,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:            "lease-holder",
						Image:           image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"python", "-c", "import time; time.sleep(3600000)"},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:                           resource.MustParse("10m"),
								corev1.ResourceMemory:                        resource.MustParse("16Mi"),
								corev1.ResourceName(lease.Spec.GPUResource): resource.MustParse("1"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:                           resource.MustParse("50m"),
								corev1.ResourceMemory:                        resource.MustParse("32Mi"),
								corev1.ResourceName(lease.Spec.GPUResource): resource.MustParse("1"),
							},
						},
					}},
				},
			},
		},
	}
}

func surgeJobName(lease *heterov1.GPUAllocation) string { return lease.Name + surgeJobSuffix }

func newCondition(status metav1.ConditionStatus, reason, msg string) metav1.Condition {
	return metav1.Condition{Type: ConditionSurgeReady, Status: status, Reason: reason, Message: msg}
}

func (r *GPUAllocationReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager wires watches: the lease itself, its lease Deployment, and Jobs in its namespace.
func (r *GPUAllocationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &heterov1.GPUAllocation{}, ".spec.leaseDeployment", func(obj client.Object) []string {
		return []string{obj.(*heterov1.GPUAllocation).Spec.LeaseDeployment}
	}); err != nil {
		return err
	}
	wl := &unstructured.Unstructured{}
	wl.SetGroupVersionKind(kueueWorkloadGVK)
	return ctrl.NewControllerManagedBy(mgr).
		For(&heterov1.GPUAllocation{}).
		Watches(&appsv1.Deployment{}, handler.EnqueueRequestsFromMapFunc(r.leasesForDeployment)).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(r.leasesForJob)).
		Watches(wl, handler.EnqueueRequestsFromMapFunc(r.leasesForJob)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.leasesForJob)).
		Complete(r)
}

func (r *GPUAllocationReconciler) leasesForDeployment(ctx context.Context, obj client.Object) []reconcile.Request {
	var leases heterov1.GPUAllocationList
	if err := r.List(ctx, &leases, client.InNamespace(obj.GetNamespace()), client.MatchingFields{".spec.leaseDeployment": obj.GetName()}); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(leases.Items))
	for i := range leases.Items {
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: leases.Items[i].Namespace, Name: leases.Items[i].Name}})
	}
	return out
}

// leasesForJob enqueues the lease that owns the surge Job, or every lease whose offline label matches.
func (r *GPUAllocationReconciler) leasesForJob(ctx context.Context, obj client.Object) []reconcile.Request {
	var leases heterov1.GPUAllocationList
	if err := r.List(ctx, &leases, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(leases.Items))
	for i := range leases.Items {
		lease := &leases.Items[i]
		key, value, _ := strings.Cut(lease.Spec.OfflineJobLabel, "=")
		uid := obj.GetLabels()[kueueJobUIDLabel]
		if (uid != "" && uid == lease.Status.SurgeJobUID) || obj.GetName() == surgeJobName(lease) || obj.GetLabels()[key] == value {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: lease.Namespace, Name: lease.Name}})
		}
	}
	return out
}
