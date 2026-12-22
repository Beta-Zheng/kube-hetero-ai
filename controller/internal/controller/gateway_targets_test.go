package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/prometheus/client_golang/prometheus/testutil"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

func newAdmittedSurgeWorkload(lease *heterov1.GPUAllocation, jobUID string) *unstructured.Unstructured {
	wl := newWorkload("job-"+surgeJobName(lease)+"-abc", map[string]string{kueueJobUIDLabel: jobUID})
	wl.Object["spec"] = map[string]any{
		"queueName": lease.Spec.QueueName,
		"active":    true,
	}
	wl.Object["status"] = map[string]any{
		"admission": map[string]any{
			"clusterQueue": "hetero-cluster-queue",
		},
		"conditions": []any{
			map[string]any{"type": "QuotaReserved", "status": "True"},
			map[string]any{"type": "Admitted", "status": "True"},
		},
	}
	return wl
}

type multiReplicaRemote struct {
	mu         sync.Mutex
	agentMode  string
	agentReady bool
	inflight   int
	registered map[string]bool
	routable   map[string]bool
	regCalls   map[string]int
}

func newMultiReplicaRemote() *multiReplicaRemote {
	return &multiReplicaRemote{
		agentMode:  remotenode.ModeOffline,
		registered: make(map[string]bool),
		routable:   make(map[string]bool),
		regCalls:   make(map[string]int),
	}
}

func (m *multiReplicaRemote) SetServingMode(_ context.Context, _ string, mode string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.agentMode = mode
	return nil
}

func (m *multiReplicaRemote) RegisterNode(_ context.Context, gatewayURL string, _ heterov1.NodeRegistration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.regCalls[gatewayURL]++
	m.registered[gatewayURL] = true
	return nil
}

func (m *multiReplicaRemote) GetBackendState(_ context.Context, _ string) (remotenode.BackendState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.inflight
	return remotenode.BackendState{
		ServingMode: m.agentMode,
		Ready:       m.agentReady && m.agentMode == remotenode.ModeOnline,
		Inflight:    &n,
	}, nil
}

func (m *multiReplicaRemote) GatewayState(_ context.Context, gatewayURL string, _ heterov1.NodeRegistration) (bool, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	reg := m.registered[gatewayURL]
	return reg, reg && m.routable[gatewayURL], nil
}

func TestParseGatewayServiceURL(t *testing.T) {
	cases := []struct {
		raw       string
		defaultNS string
		wantSvc   string
		wantNS    string
		wantPort  int32
		wantIsSvc bool
	}{
		{"http://gateway.kube-hetero-ai.svc.cluster.local:8080", "default", "gateway", "kube-hetero-ai", 8080, true},
		{"http://gateway.kube-hetero-ai.svc:8080", "default", "gateway", "kube-hetero-ai", 8080, true},
		{"http://gateway:8080", "kube-hetero-ai", "gateway", "kube-hetero-ai", 8080, true},
		{"https://gateway.prod", "default", "gateway", "prod", 443, true},
		{"http://127.0.0.1:8080", "kube-hetero-ai", "", "", 0, false},
		{"http://localhost:8080", "kube-hetero-ai", "", "", 0, false},
	}
	for _, tc := range cases {
		_, svc, ns, port, isSvc := parseGatewayServiceURL(tc.raw, tc.defaultNS)
		if isSvc != tc.wantIsSvc || svc != tc.wantSvc || ns != tc.wantNS || port != tc.wantPort {
			t.Fatalf("parseGatewayServiceURL(%q) = (%q, %q, %d, %v); want (%q, %q, %d, %v)",
				tc.raw, svc, ns, port, isSvc, tc.wantSvc, tc.wantNS, tc.wantPort, tc.wantIsSvc)
		}
	}
}

func TestReconcileMultiReplicaGatewayConsistency(t *testing.T) {
	scheme := testScheme(t)
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

	port := int32(8080)
	portName := "http"
	readyTrue := true
	readyFalse := false
	termTrue := true

	epSlice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gateway-abc",
			Namespace: testNamespace,
			Labels: map[string]string{
				discoveryv1.LabelServiceName: "gateway",
			},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports: []discoveryv1.EndpointPort{
			{Name: &portName, Port: &port},
		},
		Endpoints: []discoveryv1.Endpoint{
			{Addresses: []string{"10.244.0.10"}, Conditions: discoveryv1.EndpointConditions{Ready: &readyTrue}},
			{Addresses: []string{"10.244.0.11"}, Conditions: discoveryv1.EndpointConditions{Ready: &readyTrue}},
			{Addresses: []string{"10.244.0.12"}, Conditions: discoveryv1.EndpointConditions{Ready: &readyTrue}},
			{Addresses: []string{"10.244.0.13"}, Conditions: discoveryv1.EndpointConditions{Ready: &readyFalse}},
			{Addresses: []string{"10.244.0.14"}, Conditions: discoveryv1.EndpointConditions{Ready: &readyTrue, Terminating: &termTrue}},
		},
	}

	lease := newLease()
	lease.UID = "lease-uid-1"
	lease.Spec.SurgeJob.GatewayURL = "http://gateway.kube-hetero-ai.svc.cluster.local:8080"
	lease.Status.Phase = heterov1.AllocationPhasePreempting
	reqTime := metav1.NewTime(now)
	lease.Status.SurgeRequestedAt = &reqTime

	dep := newDeployment(2)
	surgeJob := (&GPUAllocationReconciler{}).surgeJob(lease)
	surgeJob.UID = "surge-uid-1"
	lease.Status.SurgeJobName = surgeJob.Name
	lease.Status.SurgeJobUID = string(surgeJob.UID)
	suspend := false
	surgeJob.Spec.Suspend = &suspend
	surgeJob.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: heterov1.GroupVersion.String(),
		Kind:       "GPUAllocation",
		Name:       lease.Name,
		UID:        lease.UID,
		Controller: &readyTrue,
	}}
	wl := newAdmittedSurgeWorkload(lease, string(surgeJob.UID))

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&heterov1.GPUAllocation{}).
		WithObjects(lease, dep, surgeJob, wl, epSlice).
		Build()

	remote := newMultiReplicaRemote()
	remote.agentReady = true
	r := &GPUAllocationReconciler{
		Client: c,
		Scheme: scheme,
		Remote: remote,
		Now:    func() time.Time { return now },
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: testGPUAllocation}}

	// 1. completeSurge must register on all 3 ready replicas and skip not-ready / terminating ones.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("completeSurge reconcile: %v", err)
	}
	for _, url := range []string{"http://10.244.0.10:8080", "http://10.244.0.11:8080", "http://10.244.0.12:8080"} {
		if remote.regCalls[url] != 1 {
			t.Fatalf("expected 1 registration on %s, got %d", url, remote.regCalls[url])
		}
	}
	for _, skipped := range []string{"http://10.244.0.13:8080", "http://10.244.0.14:8080"} {
		if remote.regCalls[skipped] != 0 {
			t.Fatalf("expected 0 registrations on %s, got %d", skipped, remote.regCalls[skipped])
		}
	}

	// 2. Simulate one replica missing registration (drift): steady reconcile must detect and repair only that replica.
	remote.mu.Lock()
	remote.registered["http://10.244.0.12:8080"] = false
	remote.routable["http://10.244.0.10:8080"] = true
	remote.routable["http://10.244.0.11:8080"] = true
	remote.mu.Unlock()

	now = now.Add(1 * time.Second)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("steady drift reconcile: %v", err)
	}
	var got heterov1.GPUAllocation
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.DriftCorrections != 1 {
		t.Fatalf("DriftCorrections = %d, want 1", got.Status.DriftCorrections)
	}
	if got.Status.ReadyObservedAt != nil {
		t.Fatalf("ReadyObservedAt should stay nil while a replica drifted")
	}
	if remote.regCalls["http://10.244.0.12:8080"] != 2 {
		t.Fatalf("expected re-registration on drifted replica, got %d", remote.regCalls["http://10.244.0.12:8080"])
	}
	if v := testutil.ToFloat64(gatewayReplicasRegisteredGauge.WithLabelValues(testGPUAllocation)); v != 2 {
		t.Fatalf("registered gauge = %v, want 2", v)
	}

	// 3. All 3 registered, but 1 still not routable -> ConditionSurgeReady must stay False (GatewayNotRoutable).
	now = now.Add(1 * time.Second)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("steady waiting routable reconcile: %v", err)
	}
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionSurgeReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "GatewayNotRoutable" {
		t.Fatalf("unexpected condition while 2/3 routable: %+v", cond)
	}
	if got.Status.ReadyObservedAt != nil {
		t.Fatalf("ReadyObservedAt should stay nil until all ready replicas are routable")
	}

	// 4. All 3 replicas routable -> ConditionSurgeReady=True, ReadyObservedAt recorded, convergence metric exported.
	remote.mu.Lock()
	remote.routable["http://10.244.0.12:8080"] = true
	remote.mu.Unlock()

	now = now.Add(500 * time.Millisecond)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("steady converged reconcile: %v", err)
	}
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond = meta.FindStatusCondition(got.Status.Conditions, ConditionSurgeReady)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "Online" {
		t.Fatalf("expected Online condition when all 3 replicas converged, got %+v", cond)
	}
	if got.Status.ReadyObservedAt == nil || got.Status.LastReadyMs != 2500 {
		t.Fatalf("expected ReadyObservedAt set and LastReadyMs=2500, got %+v / %d", got.Status.ReadyObservedAt, got.Status.LastReadyMs)
	}
	if v := testutil.ToFloat64(gatewayReplicasReadyGauge.WithLabelValues(testGPUAllocation)); v != 3 {
		t.Fatalf("ready gauge = %v, want 3", v)
	}
	if v := testutil.ToFloat64(gatewayReplicasRoutableGauge.WithLabelValues(testGPUAllocation)); v != 3 {
		t.Fatalf("routable gauge = %v, want 3", v)
	}
	if v := testutil.ToFloat64(gatewayConvergenceGauge.WithLabelValues(testGPUAllocation)); v != 2500 {
		t.Fatalf("convergence gauge = %v, want 2500", v)
	}
}

func TestReconcileZeroReadyGatewayReplicas(t *testing.T) {
	scheme := testScheme(t)
	readyFalse := false
	port := int32(8080)
	epSlice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gateway-empty",
			Namespace: testNamespace,
			Labels:    map[string]string{discoveryv1.LabelServiceName: "gateway"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Port: &port}},
		Endpoints: []discoveryv1.Endpoint{
			{Addresses: []string{"10.244.0.10"}, Conditions: discoveryv1.EndpointConditions{Ready: &readyFalse}},
		},
	}

	lease := newLease()
	lease.UID = "lease-uid-2"
	lease.Spec.SurgeJob.GatewayURL = "http://gateway.kube-hetero-ai.svc.cluster.local:8080"
	lease.Status.Phase = heterov1.AllocationPhaseOnline
	dep := newDeployment(2)
	readyTrue := true
	surgeJob := (&GPUAllocationReconciler{}).surgeJob(lease)
	surgeJob.UID = "surge-uid-empty"
	lease.Status.SurgeJobName = surgeJob.Name
	lease.Status.SurgeJobUID = string(surgeJob.UID)
	suspend := false
	surgeJob.Spec.Suspend = &suspend
	surgeJob.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: heterov1.GroupVersion.String(),
		Kind:       "GPUAllocation",
		Name:       lease.Name,
		UID:        lease.UID,
		Controller: &readyTrue,
	}}
	wl := newAdmittedSurgeWorkload(lease, string(surgeJob.UID))

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&heterov1.GPUAllocation{}).
		WithObjects(lease, dep, surgeJob, wl, epSlice).
		Build()

	remote := newMultiReplicaRemote()
	remote.agentMode = remotenode.ModeOnline
	remote.agentReady = true

	r := &GPUAllocationReconciler{Client: c, Scheme: scheme, Remote: remote}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: testGPUAllocation}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var got heterov1.GPUAllocation
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionSurgeReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "GatewayNotReady" {
		t.Fatalf("expected GatewayNotReady condition, got %+v", cond)
	}
	if v := testutil.ToFloat64(gatewayReplicasReadyGauge.WithLabelValues(testGPUAllocation)); v != 0 {
		t.Fatalf("ready gauge = %v, want 0", v)
	}
}
