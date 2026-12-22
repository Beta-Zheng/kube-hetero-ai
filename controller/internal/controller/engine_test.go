package controller

import (
	"context"
	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"testing"
	"time"
)

const gpuUUID = "GPU-12345678-aaaa-bbbb-cccc-123456789abc"

type engineRemote struct {
	*fakeRemote
	state    remotenode.BackendState
	lastMode string
}

func (m *engineRemote) GetBackendState(context.Context, string) (remotenode.BackendState, error) {
	return m.state, nil
}
func (m *engineRemote) SetEngine(_ context.Context, _ string, c remotenode.EngineCommand) error {
	m.lastMode = c.Mode
	if c.Mode == "offline" || c.Mode == "sleep" {
		m.state.ServingMode = "offline"
		m.state.Ready = false
	} else if m.state.Phase == "Ready" {
		m.state.ServingMode = "online"
		m.state.Ready = true
	}
	return nil
}

func TestManagedHandoff(t *testing.T) {
	l := newLease()
	l.Spec.Node.DeviceUUID = gpuUUID
	l.Spec.GPUResource = deviceResource(gpuUUID)
	h := newHarness(t, l, newDeployment(2))
	n := 0
	m := &engineRemote{fakeRemote: h.remote, state: remotenode.BackendState{EngineState: remotenode.EngineState{DeviceUUID: gpuUUID, Allocation: l.Namespace + "/" + l.Name, Revision: "one", Phase: "Idle"}, ReadyReported: true, Inflight: &n, ServingMode: "offline"}}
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
	l.Spec.GPUResource = deviceResource(gpuUUID)
	other := l.DeepCopy()
	other.Name = "duplicate"
	other.Namespace = "another"
	h := newHarness(t, l, other, newDeployment(2))
	if err := h.reconciler().checkDevice(context.Background(), l); err == nil {
		t.Fatal("duplicate device accepted")
	}
}

func TestScaleDownCostWindow(t *testing.T) {
	l := newLease()
	now := time.Unix(1000, 0)
	ready := metav1.NewTime(now)
	l.Status.Phase = heterov1.AllocationPhaseOnline
	l.Status.ReadyObservedAt = &ready
	l.Status.LastReadyMs = 2300
	if scaleDownDelay(l, false, now) != 0 {
		t.Fatal("default must not delay")
	}
	l.Spec.MaxScaleDownDelaySeconds = 2
	if scaleDownDelay(l, false, now) != 2*time.Second {
		t.Fatal("missing cap")
	}
	l = l.DeepCopy()
	if scaleDownDelay(l, false, now.Add(time.Second)) != time.Second {
		t.Fatal("delay was extended")
	}
	if scaleDownDelay(l, false, now.Add(2*time.Second)) != 0 {
		t.Fatal("delay did not expire")
	}
	if scaleDownDelay(l, true, now) != 0 || l.Status.ScaleDownSinceMs != 0 {
		t.Fatal("surge did not cancel delay")
	}
	l.Spec.MaxScaleDownDelaySeconds = 60
	if scaleDownDelay(l, false, now) != 2300*time.Millisecond {
		t.Fatal("last readiness cost ignored")
	}
	l.DeletionTimestamp = &ready
	if scaleDownDelay(l, false, now) != 0 {
		t.Fatal("deletion delayed")
	}
}

func TestVerifiedSleepHandoff(t *testing.T) {
	l := newLease()
	l.Spec.Node.DeviceUUID = gpuUUID
	l.Spec.GPUResource = deviceResource(gpuUUID)
	l.Spec.SleepOnScaleDown = true
	h := newHarness(t, l, newDeployment(2))
	n := 0
	m := &engineRemote{fakeRemote: h.remote, state: remotenode.BackendState{EngineState: remotenode.EngineState{DeviceUUID: gpuUUID, Allocation: l.Namespace + "/" + l.Name, Revision: "one", Phase: "Ready"}, ReadyReported: true, Inflight: &n, ServingMode: "offline"}}
	step := func(expectErr bool) {
		t.Helper()
		r := h.reconciler()
		r.Remote = m
		_, err := r.Reconcile(context.Background(), h.req)
		if (err != nil) != expectErr {
			t.Fatalf("unexpected error %v", err)
		}
	}
	step(false)
	step(false)
	h.setReplicas(1)
	step(false)
	if m.lastMode != "sleep" {
		t.Fatal("missing sleep command")
	}
	m.state.Phase = "Sleeping"
	step(true)
	if _, err := h.surgeJob(); err != nil {
		t.Fatal("no memory evidence", err)
	}
	used, limit := int64(51), int64(50)
	m.state.UsedMiB = &used
	m.state.IdleMaxMiB = &limit
	step(true)
	if _, err := h.surgeJob(); err != nil {
		t.Fatal("over limit", err)
	}
	used = 40
	step(false)
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if _, err := h.surgeJob(); !errors.IsNotFound(err) {
		t.Fatal("placeholder retained", err)
	}
	step(false)
	h.assertPhase(heterov1.AllocationPhaseOffline)
	h.setReplicas(2)
	step(false)
	m.state.Phase = "Waking"
	step(false)
	h.assertPhase(heterov1.AllocationPhasePreempting)
	m.state.Phase = "Ready"
	step(false)
	h.assertPhase(heterov1.AllocationPhaseOnline)
}
