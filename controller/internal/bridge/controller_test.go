package bridge

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeKube 是 KubeAPI 的测试替身：用内存 map 保存 Job 状态，并记录每次挂起/恢复操作。
type fakeKube struct {
	replicas int32
	jobs     map[string]BatchJob
	patches  []string
}

// GetDeploymentReplicas 直接返回预设副本数，忽略命名空间与名称参数。
func (f *fakeKube) GetDeploymentReplicas(_ context.Context, _, _ string) (int32, error) {
	return f.replicas, nil
}

// ListBatchJobs 返回当前全部 Job；map 遍历顺序不稳定，测试不依赖返回顺序。
func (f *fakeKube) ListBatchJobs(_ context.Context, _, _ string) ([]BatchJob, error) {
	out := make([]BatchJob, 0, len(f.jobs))
	for _, j := range f.jobs {
		out = append(out, j)
	}
	return out, nil
}

// SetJobSuspended 更新内存中 Job 的挂起状态，并以 "name:suspend=true/false" 记录操作。
func (f *fakeKube) SetJobSuspended(_ context.Context, _, name string, suspend bool) error {
	j := f.jobs[name]
	j.Suspended = suspend
	f.jobs[name] = j
	if suspend {
		f.patches = append(f.patches, name+":suspend=true")
	} else {
		f.patches = append(f.patches, name+":suspend=false")
	}
	return nil
}

// fakeAgent 是 AgentAPI 的测试替身，记录每次槽位模式切换的目标 URL 与模式。
type fakeAgent struct {
	modes []string
}

// SetSlotMode 以 "url->mode" 的形式记录一次模式切换。
func (a *fakeAgent) SetSlotMode(_ context.Context, url, mode string) error {
	a.modes = append(a.modes, url+"->"+mode)
	return nil
}

// fakeGateway 是 GatewayAPI 的测试替身，记录所有注册到自己身上的节点。
type fakeGateway struct {
	registered []NodeRegistration
}

// RegisterNode 仅记录注册请求，不做真实网络调用。
func (g *fakeGateway) RegisterNode(_ context.Context, _ string, node NodeRegistration) error {
	g.registered = append(g.registered, node)
	return nil
}

// TestSlotBridgePreemptionAndRecoveryLifecycle 覆盖完整状态机：稳态无操作 ->
// 扩容挂起离线 Job 并注册 Slot-1 -> 重复调谐幂等 -> 缩容先摘流再恢复 Job ->
// /metrics 输出正确指标。
func TestSlotBridgePreemptionAndRecoveryLifecycle(t *testing.T) {
	kube := &fakeKube{
		replicas: 1,
		jobs: map[string]BatchJob{
			"offline-eval-1": {Name: "offline-eval-1", Suspended: false, Active: 1},
			"offline-done-0": {Name: "offline-done-0", Suspended: false, Succeeded: 1},
		},
	}
	ag := &fakeAgent{}
	gw := &fakeGateway{}

	ctrl := NewController(Config{
		Namespace:       "kube-hetero-ai",
		LeaseDeployment: "online-slot-lease",
		JobLabel:        "hetero.ai/workload=offline-batch",
		GatewayURL:      "http://gateway:8080",
		Slot1AgentURL:   "http://c500-slot1:8003",
		Slot1Node: NodeRegistration{
			NodeID:      "moark-c500-slot1",
			URL:         "http://c500-slot1:8003",
			Vendor:      "metax",
			GPUModel:    "MetaX-C500-64G",
			Region:      "cn-east",
			Preemptible: true,
		},
		PollInterval: time.Second,
	}, kube, ag, gw)

	ctx := context.Background()

	// 1. Steady colocated state (replicas=1) does nothing
	if err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ctrl.IsSurgeOnline() || len(kube.patches) != 0 || len(ag.modes) != 0 {
		t.Fatalf("expected no actions in steady colocated state")
	}

	// 2. KEDA scales 1 -> 2: suspend offline Job, bring Slot-1 online, register in Gateway
	kube.replicas = 2
	if err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("surge reconcile error: %v", err)
	}
	if !ctrl.IsSurgeOnline() {
		t.Fatalf("expected surgeOnline=true")
	}
	if !kube.jobs["offline-eval-1"].Suspended {
		t.Fatalf("expected offline-eval-1 to be suspended")
	}
	if kube.jobs["offline-done-0"].Suspended {
		t.Fatalf("completed job should not be patched")
	}
	if len(ag.modes) != 1 || ag.modes[0] != "http://c500-slot1:8003->online" {
		t.Fatalf("unexpected agent transitions: %v", ag.modes)
	}
	if len(gw.registered) != 1 || gw.registered[0].NodeID != "moark-c500-slot1" {
		t.Fatalf("unexpected gateway registrations: %v", gw.registered)
	}

	// 3. Repeated reconcile at replicas=2 is idempotent
	if err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("idempotent reconcile error: %v", err)
	}
	if len(gw.registered) != 1 || len(kube.patches) != 1 {
		t.Fatalf("expected idempotent reconcile, got patches=%v reg=%v", kube.patches, gw.registered)
	}

	// 4. KEDA scales back 2 -> 1: drain Slot-1 offline and resume offline Job
	kube.replicas = 1
	if err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("recovery reconcile error: %v", err)
	}
	if ctrl.IsSurgeOnline() {
		t.Fatalf("expected surgeOnline=false after scale down")
	}
	if kube.jobs["offline-eval-1"].Suspended {
		t.Fatalf("expected offline-eval-1 to be resumed")
	}
	if len(ag.modes) != 2 || ag.modes[1] != "http://c500-slot1:8003->offline" {
		t.Fatalf("unexpected agent modes after recovery: %v", ag.modes)
	}

	// 5. Verify Prometheus /metrics exposition output
	rec := httptest.NewRecorder()
	ctrl.MetricsHandler(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, "hetero_slot_bridge_preemptions_total 1") || !strings.Contains(body, "hetero_slot_bridge_online_slots 1") {
		t.Fatalf("unexpected metrics output:\n%s", body)
	}
}
