package controller

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

func drainCondition(err error) metav1.Condition {
	if errors.Is(err, errDraining) {
		return newCondition(metav1.ConditionFalse, "Draining", "waiting for requests to drain and GPU release confirmation when required")
	}
	return newCondition(metav1.ConditionFalse, "DrainFailed", err.Error())
}

func recordDrainStatus(lease *heterov1.GPUAllocation, err error) {
	cond := drainCondition(err)
	cond.ObservedGeneration = lease.Generation
	meta.SetStatusCondition(&lease.Status.Conditions, cond)
}

// endSurge drains the backend and withdraws the surge so Kueue can re-admit offline workloads.
func (r *GPUAllocationReconciler) endSurge(ctx context.Context, lease *heterov1.GPUAllocation) error {
	defer measureStage("drain_step")()
	if err := r.setAgentMode(ctx, lease, remotenode.ModeOffline); err != nil {
		return fmt.Errorf("disable new inference requests: %w", err)
	}
	lease.Status.Phase = heterov1.AllocationPhaseDraining
	lease.Status.AgentReady = nil
	lease.Status.ObservedSlotMode = ""
	state, err := r.engineState(ctx, lease)
	if err != nil {
		return err
	}
	lease.Status.ObservedSlotMode = state.SlotMode
	lease.Status.AgentReady = &state.Ready
	if state.SlotMode != remotenode.ModeOffline || state.Ready || state.Inflight == nil || *state.Inflight != 0 {
		return errDraining
	}
	if lease.Spec.Node.DeviceUUID != "" && state.Phase != "Released" {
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
