package controller

import (
	"context"
	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
	"k8s.io/apimachinery/pkg/api/errors"
	"testing"
)

const gpuUUID = "GPU-12345678-aaaa-bbbb-cccc-123456789abc"

type engineRemote struct {
	*fakeRemote
	state remotenode.SlotState
}

func (m *engineRemote) GetSlotState(context.Context, string) (remotenode.SlotState, error) {
	return m.state, nil
}
func (m *engineRemote) SetEngine(_ context.Context, _ string, c remotenode.EngineCommand) error {
	if c.Mode == "offline" {
		m.state.SlotMode = "offline"
		m.state.Ready = false
	} else if m.state.Phase == "Ready" {
		m.state.SlotMode = "online"
		m.state.Ready = true
	}
	return nil
}

func TestManagedHandoff(t *testing.T) {
	l := newLease()
	l.Spec.Node.DeviceUUID = gpuUUID
	h := newHarness(t, l, newDeployment(2))
	n := 0
	m := &engineRemote{h.remote, remotenode.SlotState{EngineState: remotenode.EngineState{DeviceUUID: gpuUUID, Allocation: l.Namespace + "/" + l.Name, Revision: "one", Phase: "Idle"}, ReadyReported: true, Inflight: &n, SlotMode: "offline"}}
	step := func(wantErr bool) {
		t.Helper()
		r := h.reconciler()
		r.Remote = m
		_, err := r.Reconcile(context.Background(), h.req)
		if (err != nil) != wantErr {
			t.Fatalf("unexpected reconcile result %v", err)
		}
	}
	step(false)
	for _, p := range []string{"Loading", "Warming", "Failed"} {
		m.state.Phase = p
		step(false)
		h.assertPhase(heterov1.AllocationPhasePreempting)
		if _, regs := m.calls(); regs != 0 {
			t.Fatal("registered before warmup")
		}
	}
	m.state.Phase = "Ready"
	step(false)
	h.assertPhase(heterov1.AllocationPhaseOnline)
	h.setReplicas(1)
	n = 1
	step(false)
	h.assertPhase(heterov1.AllocationPhaseDraining)
	n = 0
	for _, p := range []string{"Releasing", "Failed", ""} {
		m.state.Phase = p
		step(p == "")
		if _, err := h.surgeJob(); err != nil {
			t.Fatal("quota lost before release", err)
		}
	}
	m.state.Phase = "Released"
	m.state.DeviceUUID = "other"
	step(true)
	m.state.DeviceUUID = gpuUUID
	m.state.ReadyReported = false
	step(true)
	if _, err := h.surgeJob(); err != nil {
		t.Fatal(err)
	}
	m.state.ReadyReported = true
	step(true)
	used, limit := int64(51), int64(50)
	m.state.UsedMiB = &used
	m.state.IdleMaxMiB = &limit
	step(true)
	if _, err := h.surgeJob(); err != nil {
		t.Fatal("bad memory evidence released quota", err)
	}
	used = 50
	step(false)
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if _, err := h.surgeJob(); !errors.IsNotFound(err) {
		t.Fatalf("expected deleted placeholder: %v", err)
	}
	if h.lease().Status.EnginePhase != "Released" {
		t.Fatal("release not persisted")
	}
}

func TestDuplicateDeviceBlocked(t *testing.T) {
	l := newLease()
	l.Spec.Node.DeviceUUID = gpuUUID
	other := l.DeepCopy()
	other.Name = "duplicate"
	h := newHarness(t, l, other, newDeployment(2))
	if err := h.reconciler().checkDevice(context.Background(), l); err == nil {
		t.Fatal("duplicate device accepted")
	}
}
