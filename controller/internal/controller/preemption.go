package controller

import (
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

// beginSurge creates the high-priority surge Job so Kueue preempts offline workloads, then moves to Preempting.
func (r *GPUAllocationReconciler) beginSurge(ctx context.Context, lease *heterov1.GPUAllocation) (ctrl.Result, metav1.Condition, error) {
	if lease.Spec.Node.DeviceUUID != "" {
		if err := r.checkDevice(ctx, lease); err != nil {
			return ctrl.Result{}, newCondition(metav1.ConditionFalse, "DeviceConflict", err.Error()), err
		}
		if _, err := r.engineState(ctx, lease); err != nil {
			return ctrl.Result{}, newCondition(metav1.ConditionFalse, "DeviceMismatch", err.Error()), err
		}
	}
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
// offline pod uses the elastic resource any more.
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
		if err := r.stopUnadmittedEngine(ctx, lease); err != nil {
			return ctrl.Result{}, metav1.Condition{}, err
		}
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
		if err := r.stopUnadmittedEngine(ctx, lease); err != nil {
			return ctrl.Result{}, metav1.Condition{}, err
		}
		return ctrl.Result{RequeueAfter: requeueWhilePreempting},
			newCondition(metav1.ConditionFalse, "Preempting", fmt.Sprintf("waiting for %d offline pod(s) to terminate", active)),
			nil
	}

	admitted, err := r.admitted(ctx, lease)
	if err != nil {
		return ctrl.Result{}, newCondition(metav1.ConditionFalse, "AdmissionCheckFailed", err.Error()), err
	}
	if !admitted {
		// 上一次切换可能在远端成功后写回失败。
		observed, readErr := r.readAgent(ctx, lease.Spec.Node.AgentURL)
		if readErr == nil && (observed.ServingMode == remotenode.ModeOnline || lease.Spec.Node.DeviceUUID != "" && observed.Phase != "Idle" && observed.Phase != "Released" && observed.Phase != "Sleeping") {
			readErr = r.setAgentMode(ctx, lease, remotenode.ModeOffline)
		}
		return ctrl.Result{RequeueAfter: requeueWhilePreempting}, newCondition(metav1.ConditionFalse, "PendingAdmission", "waiting for the current Kueue Workload"), readErr
	}
	if lease.Spec.Node.DeviceUUID != "" {
		if err := r.checkDevice(ctx, lease); err != nil {
			return ctrl.Result{}, newCondition(metav1.ConditionFalse, "DeviceConflict", err.Error()), err
		}
	}
	if err := r.setAgentMode(ctx, lease, remotenode.ModeOnline); err != nil {
		return ctrl.Result{}, newCondition(metav1.ConditionFalse, "AgentCallFailed", err.Error()), fmt.Errorf("enable online inference: %w", err)
	}
	if lease.Spec.Node.DeviceUUID != "" {
		state, err := r.engineState(ctx, lease)
		if err != nil {
			return ctrl.Result{}, newCondition(metav1.ConditionFalse, "EngineReadFailed", err.Error()), err
		}
		if state.BatchPod != "" || state.Phase != "Ready" || !state.Ready || state.ServingMode != remotenode.ModeOnline {
			return ctrl.Result{RequeueAfter: requeueWhilePreempting}, newCondition(metav1.ConditionFalse, "EnginePending", "waiting for model load and warmup: "+state.Phase), nil
		}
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
		return ctrl.Result{}, newCondition(metav1.ConditionFalse, "GatewayCallFailed", err.Error()), fmt.Errorf("register backend in gateway: %w", err)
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
