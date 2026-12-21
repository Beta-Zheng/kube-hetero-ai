package controller

import (
	"context"

	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

func (r *GPUAllocationReconciler) readAgent(ctx context.Context, url string) (remotenode.SlotState, error) {
	defer measureStage("agent_read")()
	return r.Remote.GetSlotState(ctx, url)
}
func (r *GPUAllocationReconciler) setAgentMode(ctx context.Context, url, mode string) error {
	defer measureStage("agent_set")()
	return r.Remote.SetSlotMode(ctx, url, mode)
}
