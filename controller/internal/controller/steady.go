package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

// enforceOfflineInvariants removes what must not exist while the backend is offline: the surge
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
// after the switch to online, and for as long as the backend is online without its engine having
// been seen ready. Bounded by readinessProbeWindow so a backend that never becomes ready falls back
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
// pushes a switch; serving_mode lives in the agent's memory, and the gateway routing table in the
// gateway's, so either can lose it (agent restart, gateway restart) or have it changed underneath
// the lease. Read both back and re-apply what the lease says when they disagree.
//
// An unreachable agent is reported, not treated as drift: there is nothing to compare against,
// and the next resync looks again.
func (r *GPUAllocationReconciler) reconcileSteady(ctx context.Context, lease *heterov1.GPUAllocation, want string, resync time.Duration) (ctrl.Result, metav1.Condition, error) {
	res := ctrl.Result{RequeueAfter: resync}
	steadyReason, steadyMsg := "Offline", "no surge requested"
	if want == remotenode.ModeOnline {
		steadyReason, steadyMsg = "Online", "surge backend is registered in the gateway"
	}

	// Only a read-back that disagrees with the lease is drift (see the driftCorrections field
	// description). Removing surge objects whose Job was deleted with Background propagation is
	// normal cascade cleanup: they can still be visible on the resync right after a release, and
	// counting them made a clean preempt/release cycle look like a correction. Cleanup stays
	// observable via its own event and condition, but never increments driftCorrections.
	var cleanupNotes []string
	var corrected []string
	observed, err := r.engineState(ctx, lease)
	if lease.Spec.Node.DeviceUUID != "" {
		state := observed
		if err != nil {
			return res, newCondition(metav1.ConditionFalse, "EngineReadFailed", err.Error()), err
		}
		if want == remotenode.ModeOffline && (lease.Spec.BatchEngine || state.BatchPod != "") && state.ServingMode == "offline" && !state.Ready && state.Inflight != nil && *state.Inflight == 0 && (state.Phase == "Idle" || state.Phase == "Released" || state.Phase == "Sleeping") {
			var pod string
			var e error
			if lease.Spec.BatchEngine {
				pod, e = r.batchPod(ctx, lease)
			}
			if pod != "" || state.BatchPod != "" {
				mode := remotenode.ModeOffline
				if pod != "" {
					mode = "batch"
				} else if state.Phase == "Sleeping" && lease.Spec.SleepOnScaleDown {
					mode = remotenode.ModeSleep
				}
				if cmdErr := r.commandEngine(ctx, lease, mode, pod); cmdErr != nil {
					return res, newCondition(metav1.ConditionFalse, "BatchCommandFailed", cmdErr.Error()), cmdErr
				}
			}
			if e != nil {
				return res, newCondition(metav1.ConditionFalse, "BatchBindingFailed", e.Error()), e
			}
		}
		if want == remotenode.ModeOffline && (state.ServingMode != "offline" || state.Ready || state.Inflight == nil || *state.Inflight != 0 || (state.Phase != "Idle" && state.Phase != "Released" && !(lease.Spec.SleepOnScaleDown && state.Phase == "Sleeping"))) {
			lease.Status.Phase = heterov1.AllocationPhaseDraining
			return ctrl.Result{RequeueAfter: requeueWhilePreempting}, drainCondition(errDraining), nil
		}
		if want == remotenode.ModeOnline && (state.Phase != "Ready" || state.ServingMode != "online") {
			lease.Status.Phase = heterov1.AllocationPhasePreempting
			return ctrl.Result{RequeueAfter: requeueWhilePreempting}, newCondition(metav1.ConditionFalse, "EnginePending", "recheck admission before restarting engine"), nil
		}
	}
	if want == remotenode.ModeOffline {
		n, err := r.enforceOfflineInvariants(ctx, lease)
		if err != nil {
			return res, newCondition(metav1.ConditionFalse, "CleanupFailed", err.Error()), err
		}
		if n > 0 {
			cleanupNotes = append(cleanupNotes, fmt.Sprintf("removed %d surge object(s) left behind while the backend is offline", n))
		}
	}

	if err != nil {
		return res, newCondition(metav1.ConditionFalse, "AgentUnreachable", err.Error()), nil
	}
	lease.Status.ObservedServingMode = observed.ServingMode
	ready := observed.Ready
	lease.Status.AgentReady = &ready

	if observed.ServingMode != want && lease.Spec.Node.DeviceUUID == "" {
		if err := r.setAgentMode(ctx, lease, want); err != nil {
			return res, newCondition(metav1.ConditionFalse, "AgentCallFailed", err.Error()), fmt.Errorf("re-apply serving mode %s: %w", want, err)
		}
		corrected = append(corrected, fmt.Sprintf("agent reported serving_mode=%s, re-applied %s", observed.ServingMode, want))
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
				return res, newCondition(metav1.ConditionFalse, "GatewayCallFailed", err.Error()), fmt.Errorf("re-register backend in gateway: %w", err)
			}
			if len(targets) == 1 {
				corrected = append(corrected, "backend was missing from the gateway routing table, registered again")
			} else {
				corrected = append(corrected, fmt.Sprintf("backend was missing from %d/%d gateway replica(s), registered again", len(summary.missing), len(targets)))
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
		r.Recorder.Event(lease, corev1.EventTypeWarning, "BackendDriftCorrected", msg)
	}
	return res, newCondition(metav1.ConditionFalse, "DriftCorrected", msg), nil
}
