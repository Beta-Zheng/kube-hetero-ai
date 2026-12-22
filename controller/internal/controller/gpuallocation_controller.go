// Package controller implements the External Resource Reconciler for GPUAllocation CRDs,
// translating Kueue scheduling decisions (offline Job suspension) into remote routing changes.
//
// Project-specific terminology mapping:
//   - Base and elastic backends are service instances, not GPU partitions.
//   - GPUAllocation: External Resource Reconciler syncing K8s scheduling with remote node state.
//   - Surge Job: high-priority Preemption Placeholder Job triggering Kueue preemption.
//   - Preempting phase: PendingAdmission stage waiting for Kueue admission and offline Pod termination.
package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

const (
	// surgeJobLabel marks the Job the controller creates to reserve elastic capacity for online traffic.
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
	// resyncAfterTransition is the first read-back after the backend was switched, close enough to
	// learn when the agent becomes ready without polling the agent hard all the time.
	resyncAfterTransition = 1 * time.Second
	// readinessProbeWindow bounds how long after a surge the agent is polled at the short interval
	// while the engine loads, so a backend that never becomes ready does not stay on a 1s poll.
	readinessProbeWindow = 5 * time.Minute

	// ConditionSurgeReady reports whether the backend is in the state KEDA asked for.
	ConditionSurgeReady = "SurgeReady"
)

// GPUAllocationReconciler reconciles GPUAllocation objects against the KEDA-scaled lease Deployment,
// Kueue-managed offline Jobs and the remote agent/gateway.
type GPUAllocationReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// 同一资源的下一次调谐可能先于缓存刷新，旧阶段会重复触发上线和计时。
	// 只对主资源直读，关联资源查询仍使用缓存和字段索引。
	AllocationReader client.Reader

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
// agent to online and registers the backend in the gateway. Releasing the surge deletes the surge
// Job and its Workload; Kueue then re-admits the offline workload on its own.
func (r *GPUAllocationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	defer measureStage("reconcile")()
	logger := log.FromContext(ctx)

	var lease heterov1.GPUAllocation
	reader := r.AllocationReader
	if reader == nil {
		reader = r.Client
	}
	if err := reader.Get(ctx, req.NamespacedName, &lease); err != nil {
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
	delay := scaleDownDelay(&lease, surge, r.now())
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
			err = r.setAgentMode(ctx, &lease, remotenode.ModeOffline)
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

	case !surge && delay > 0:
		// Never retain capacity after admission loss. Do not restart an engine during a hold.
		admitted, checkErr := r.admitted(ctx, &lease)
		if checkErr != nil {
			err = checkErr
			break
		}
		if admitted {
			res.RequeueAfter = min(delay, requeueWhilePreempting)
			cond = newCondition(metav1.ConditionFalse, "ScaleDownDelayed", "holding online capacity for the last measured readiness cost")
			break
		}
		fallthrough
	case !surge && (phase == heterov1.AllocationPhaseOnline || phase == heterov1.AllocationPhasePreempting || phase == heterov1.AllocationPhaseDraining):
		lease.Status.ScaleDownSinceMs = 0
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
		observeTransitions(orig, &lease)
		// Export only what has been persisted, so metrics can never run ahead of status.
		if lease.Status.Phase == heterov1.AllocationPhaseOnline && cond.Status == metav1.ConditionTrue {
			onlineBackendsGauge.WithLabelValues(lease.Name).Set(2)
		} else {
			onlineBackendsGauge.WithLabelValues(lease.Name).Set(1)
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
	if lease.Spec.CapacityUnits > 0 {
		return r.selected(ctx, lease, int64(replicas)-int64(threshold)+1)
	}
	return replicas >= threshold, nil
}

func newCondition(status metav1.ConditionStatus, reason, msg string) metav1.Condition {
	return metav1.Condition{Type: ConditionSurgeReady, Status: status, Reason: reason, Message: msg}
}

func (r *GPUAllocationReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
