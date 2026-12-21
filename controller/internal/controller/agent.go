package controller

import (
	"context"
	"fmt"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"strings"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"

	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

func (r *GPUAllocationReconciler) readAgent(ctx context.Context, url string) (remotenode.SlotState, error) {
	defer measureStage("agent_read")()
	return r.Remote.GetSlotState(ctx, url)
}
func (r *GPUAllocationReconciler) setAgentMode(ctx context.Context, lease *heterov1.GPUAllocation, mode string) error {
	defer measureStage("agent_set")()
	node := lease.Spec.Node
	if node.DeviceUUID == "" {
		return r.Remote.SetSlotMode(ctx, node.AgentURL, mode)
	}
	remote, ok := r.Remote.(interface {
		SetEngine(context.Context, string, remotenode.EngineCommand) error
	})
	if !ok {
		return fmt.Errorf("managed engine API unavailable")
	}
	state, err := r.engineState(ctx, lease)
	if err != nil {
		return err
	}
	return remote.SetEngine(ctx, node.AgentURL, remotenode.EngineCommand{DeviceUUID: node.DeviceUUID, Allocation: state.Allocation, Revision: state.Revision, Mode: mode})
}

func (r *GPUAllocationReconciler) checkDevice(ctx context.Context, lease *heterov1.GPUAllocation) error {
	reader := r.AllocationReader
	if reader == nil {
		reader = r.Client
	}
	var allocations heterov1.GPUAllocationList
	if err := reader.List(ctx, &allocations, client.InNamespace(lease.Namespace)); err != nil {
		return err
	}
	for _, other := range allocations.Items {
		if other.Name == lease.Name && other.Namespace == lease.Namespace {
			continue
		}
		if strings.EqualFold(other.Spec.Node.DeviceUUID, lease.Spec.Node.DeviceUUID) {
			return fmt.Errorf("device already referenced by %s/%s", other.Namespace, other.Name)
		}
	}
	return nil
}

func (r *GPUAllocationReconciler) engineState(ctx context.Context, lease *heterov1.GPUAllocation) (remotenode.SlotState, error) {
	state, err := r.readAgent(ctx, lease.Spec.Node.AgentURL)
	if err != nil {
		return state, err
	}
	if lease.Spec.Node.DeviceUUID != "" {
		lease.Status.EnginePhase = state.Phase
		lease.Status.ObservedDeviceUUID = state.DeviceUUID
		if state.Phase == "Released" && (state.UsedMiB == nil || state.IdleMaxMiB == nil || *state.UsedMiB < 0 || *state.UsedMiB > *state.IdleMaxMiB) {
			return state, fmt.Errorf("missing or inconsistent GPU release evidence")
		}
		if state.DeviceUUID != lease.Spec.Node.DeviceUUID || state.Allocation != lease.Namespace+"/"+lease.Name || state.Revision == "" || state.Phase == "" || !state.ReadyReported || lease.Spec.Node.Registration.URL != lease.Spec.Node.AgentURL {
			return state, fmt.Errorf("managed engine identity or health contract mismatch")
		}
	}
	return state, nil
}

func (r *GPUAllocationReconciler) stopUnadmittedEngine(ctx context.Context, lease *heterov1.GPUAllocation) error {
	if lease.Spec.Node.DeviceUUID == "" {
		return nil
	}
	state, err := r.engineState(ctx, lease)
	if err != nil {
		return err
	}
	if state.Phase == "Idle" || state.Phase == "Released" {
		return nil
	}
	return r.setAgentMode(ctx, lease, remotenode.ModeOffline)
}
