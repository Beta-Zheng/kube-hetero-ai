package controller

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/prometheus/client_golang/prometheus/testutil"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

const (
	testNamespace     = "kube-hetero-ai"
	testGPUAllocation = "c500-elastic-1"
	testGPUResource   = "hetero.ai/elastic-gpu"
	testOfflineLbl    = "hetero.ai/workload=offline-batch"
	testQueue         = "hetero-local-queue"
	testSurgeJobName  = testGPUAllocation + surgeJobSuffix
)

// fakeRemote records the side effects the reconciler performs on the agent and gateway, and
// models the little state they hold: serving_mode in the agent's memory, the routing table in the
// gateway's. Both can be perturbed by a test to simulate what a restart does to them.
type fakeRemote struct {
	inflight      int
	blocked       bool
	mu            sync.Mutex
	modes         []string
	registrations []heterov1.NodeRegistration
	modeErr       error
	registerErr   error
	// agentMode is what GetBackendState reports; SetServingMode moves it like the real agent does.
	agentMode string
	// agentReady is what GetBackendState reports for readiness.
	agentReady bool
	// stateErr makes the agent look unreachable (its /health cannot be read).
	stateErr error
	// registered is whether NodeRegistered finds the backend in the gateway routing table.
	registered bool
	// gatewayErr makes the routing table unreadable.
	gatewayErr error
	// reads counts GetBackendState calls.
	reads int
}

func (f *fakeRemote) SetServingMode(_ context.Context, _ string, mode string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.modeErr != nil {
		return f.modeErr
	}
	f.modes = append(f.modes, mode)
	f.agentMode = mode
	return nil
}

func (f *fakeRemote) RegisterNode(_ context.Context, _ string, reg heterov1.NodeRegistration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerErr != nil {
		return f.registerErr
	}
	f.registrations = append(f.registrations, reg)
	f.registered = true
	return nil
}

func (f *fakeRemote) GetBackendState(_ context.Context, _ string) (remotenode.BackendState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.stateErr != nil {
		return remotenode.BackendState{}, f.stateErr
	}
	n := f.inflight
	return remotenode.BackendState{ServingMode: f.agentMode, Ready: f.agentReady && f.agentMode == remotenode.ModeOnline, Inflight: &n}, nil
}

func (f *fakeRemote) GatewayState(_ context.Context, _ string, _ heterov1.NodeRegistration) (bool, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gatewayErr != nil {
		return false, false, f.gatewayErr
	}
	return f.registered, !f.blocked && f.registered, nil
}

func (f *fakeRemote) calls() (modes []string, regs int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.modes...), len(f.registrations)
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("client-go scheme: %v", err)
	}
	if err := heterov1.AddToScheme(s); err != nil {
		t.Fatalf("hetero scheme: %v", err)
	}
	return s
}

func newLease() *heterov1.GPUAllocation {
	return &heterov1.GPUAllocation{
		ObjectMeta: metav1.ObjectMeta{Name: testGPUAllocation, Namespace: testNamespace, Generation: 1},
		Spec: heterov1.GPUAllocationSpec{
			LeaseDeployment: "online-capacity",
			OfflineJobLabel: testOfflineLbl,
			QueueName:       testQueue,
			GPUResource:     testGPUResource,
			Node: heterov1.AllocationNode{
				AgentURL:     "http://c500-elastic-1:8000",
				Registration: heterov1.NodeRegistration{NodeID: "moark-c500-elastic-1", URL: "http://c500-elastic-1:8000", Vendor: "metax", GPUModel: "MetaX-C500-64G"},
			},
			SurgeJob: heterov1.SurgeJobSpec{GatewayURL: "http://gateway:8080"},
		},
	}
}

func newDeployment(replicas int32) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "online-capacity", Namespace: testNamespace},
		Spec:       appsv1.DeploymentSpec{Replicas: &replicas},
	}
}

func newOfflineJob(name string, suspended bool) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			Labels:    map[string]string{"hetero.ai/workload": "offline-batch"},
		},
		Spec: batchv1.JobSpec{Suspend: &suspended},
	}
}

type harness struct {
	manualAdmission bool
	t               *testing.T
	kclient         client.Client
	remote          *fakeRemote
	clock           time.Time
	req             reconcile.Request
	// deletes records (object kind/name, propagation policy) of every delete the reconciler issued.
	// The fake client has no garbage collector, so cascade deletion is asserted through the policy.
	deletes []recordedDelete
	// events is the fake recorder the reconciler publishes drift corrections to.
	events *record.FakeRecorder
}

type recordedDelete struct {
	kind      string
	name      string
	policy    metav1.DeletionPropagation
	hasPolicy bool // whether a propagation policy was sent at all
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	// The agent boots offline, as the elastic backend's agent does (DEFAULT_SERVING_MODE=offline).
	h := &harness{t: t, remote: &fakeRemote{agentMode: remotenode.ModeOffline}, clock: time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)}
	h.req = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: testGPUAllocation}}
	recordDeletes := interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		d := client.DeleteOptions{}
		d.ApplyOptions(opts)
		rec := recordedDelete{name: obj.GetName()}
		if kinds, _, _ := c.Scheme().ObjectKinds(obj); len(kinds) > 0 {
			rec.kind = kinds[0].Kind
		}
		if d.PropagationPolicy != nil {
			rec.policy, rec.hasPolicy = *d.PropagationPolicy, true
		}
		h.deletes = append(h.deletes, rec)
		return c.Delete(ctx, obj, opts...)
	}}
	h.events = record.NewFakeRecorder(16)
	h.kclient = fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithInterceptorFuncs(recordDeletes).
		WithStatusSubresource(&heterov1.GPUAllocation{}).
		Build()
	return h
}

func (h *harness) reconciler() *GPUAllocationReconciler {
	// 模拟 API Server 分配 UID 和 Kueue 在下一次协调前准入。
	if !h.manualAdmission {
		if j, err := h.surgeJob(); err == nil && j.UID == "" {
			j.UID = "uid-admitted"
			suspended := false
			j.Spec.Suspend = &suspended
			if err := h.kclient.Update(context.Background(), j); err != nil {
				h.t.Fatal(err)
			}
			w := newWorkload("job-"+testSurgeJobName+"-admit", map[string]string{kueueJobUIDLabel: string(j.UID)})
			w.Object["spec"] = map[string]any{"queueName": testQueue}
			w.Object["status"] = map[string]any{"admission": map[string]any{"clusterQueue": "test", "podSetAssignments": []any{map[string]any{"resourceUsage": map[string]any{deviceResource(gpuUUID): "1"}, "flavors": map[string]any{deviceResource(gpuUUID): "test"}}}}, "conditions": []any{map[string]any{"type": "Admitted", "status": "True"}}}
			if err := h.kclient.Create(context.Background(), w); err != nil {
				h.t.Fatal(err)
			}
		}
	}
	return &GPUAllocationReconciler{Client: h.kclient, Scheme: testScheme(h.t), Remote: h.remote, Recorder: h.events, Now: func() time.Time { return h.clock }}
}

func (h *harness) reconcile() (reconcile.Result, error) {
	h.t.Helper()
	return h.reconciler().Reconcile(context.Background(), h.req)
}

func (h *harness) lease() *heterov1.GPUAllocation {
	h.t.Helper()
	var lease heterov1.GPUAllocation
	if err := h.kclient.Get(context.Background(), h.req.NamespacedName, &lease); err != nil {
		h.t.Fatalf("get lease: %v", err)
	}
	return &lease
}

func (h *harness) surgeJob() (*batchv1.Job, error) {
	var job batchv1.Job
	err := h.kclient.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: testSurgeJobName}, &job)
	return &job, err
}

func (h *harness) setReplicas(replicas int32) {
	h.t.Helper()
	var dep appsv1.Deployment
	if err := h.kclient.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: "online-capacity"}, &dep); err != nil {
		h.t.Fatal(err)
	}
	dep.Spec.Replicas = &replicas
	if err := h.kclient.Update(context.Background(), &dep); err != nil {
		h.t.Fatal(err)
	}
}

// kueuePreemptsOffline mimics Kueue flipping the owning Job's spec.suspend after preemption.
func (h *harness) kueuePreemptsOffline(name string) {
	h.t.Helper()
	var job batchv1.Job
	if err := h.kclient.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: name}, &job); err != nil {
		h.t.Fatal(err)
	}
	suspend := true
	job.Spec.Suspend = &suspend
	if err := h.kclient.Update(context.Background(), &job); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) assertPhase(want heterov1.AllocationPhase) {
	h.t.Helper()
	lease := h.lease()
	if lease.Status.Phase != want {
		h.t.Fatalf("phase = %q, want %q (conditions=%+v)", lease.Status.Phase, want, lease.Status.Conditions)
	}
	if lease.Status.ObservedGeneration != lease.Generation {
		h.t.Fatalf("observedGeneration = %d, want %d", lease.Status.ObservedGeneration, lease.Generation)
	}
}

func TestReconcileSteadyOfflineDoesNothing(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(1), newOfflineJob("offline-1", false))
	if _, err := h.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if modes, regs := h.remote.calls(); len(modes) != 0 || regs != 0 {
		t.Fatalf("steady state must not touch agent/gateway, got modes=%v regs=%d", modes, regs)
	}
	if _, err := h.surgeJob(); !apierrors.IsNotFound(err) {
		t.Fatalf("no surge Job expected in steady state, err=%v", err)
	}
	if c := meta.FindStatusCondition(h.lease().Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "Offline" {
		t.Fatalf("condition = %+v", c)
	}
}

func TestReconcileSurgeCreatesKueueManagedPriorityJob(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", false))
	res, err := h.reconcile()
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	h.assertPhase(heterov1.AllocationPhasePreempting)
	if res.RequeueAfter != requeueWhilePreempting {
		t.Fatalf("must requeue while waiting for Kueue, got %v", res.RequeueAfter)
	}
	if modes, regs := h.remote.calls(); len(modes) != 0 || regs != 0 {
		t.Fatalf("agent/gateway must not be touched before Kueue suspended offline, got modes=%v regs=%d", modes, regs)
	}

	job, err := h.surgeJob()
	if err != nil {
		t.Fatalf("surge job must exist: %v", err)
	}
	// Kueue takes ownership through these labels; priority makes it preempt offline-batch-low.
	if job.Labels[kueueQueueLabel] != testQueue || job.Labels[kueuePriorityClassLabel] != surgePriorityClass {
		t.Fatalf("surge job kueue labels = %v", job.Labels)
	}
	if job.Labels[surgeJobLabel] != surgeJobValue {
		t.Fatalf("surge job must be labelled %s=%s, got %v", surgeJobLabel, surgeJobValue, job.Labels)
	}
	// Submitted suspended so Kueue, not the controller, decides when it runs.
	if job.Spec.Suspend == nil || !*job.Spec.Suspend {
		t.Fatalf("surge job must be created suspended")
	}
	// It must contend for the same elastic resource the offline Job holds, otherwise Kueue never preempts.
	req := job.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceName(testGPUResource)]
	if req.String() != "1" {
		t.Fatalf("surge job must request 1 %s, got %q", testGPUResource, req.String())
	}
	if len(job.OwnerReferences) != 1 || !*job.OwnerReferences[0].Controller || job.OwnerReferences[0].Kind != "GPUAllocation" {
		t.Fatalf("surge job must be owned by the GPUAllocation, got %+v", job.OwnerReferences)
	}
	if h.lease().Status.SurgeJobName != testSurgeJobName {
		t.Fatalf("status.surgeJobName = %q", h.lease().Status.SurgeJobName)
	}
	if c := meta.FindStatusCondition(h.lease().Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "Preempting" {
		t.Fatalf("condition = %+v", c)
	}
}

func TestReconcileSurgeCompletesOnlyAfterKueueSuspendsOffline(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", false), newOfflineJob("offline-2", false))
	if _, err := h.reconcile(); err != nil { // -> Preempting
		t.Fatal(err)
	}

	// Kueue suspended one of two: still waiting.
	h.kueuePreemptsOffline("offline-1")
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhasePreempting)
	if modes, _ := h.remote.calls(); len(modes) != 0 {
		t.Fatalf("backend must not go online while offline-2 still runs, modes=%v", modes)
	}
	if c := meta.FindStatusCondition(h.lease().Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "Preempting" || c.Message != "waiting for Kueue to suspend offline-2" {
		t.Fatalf("condition = %+v", c)
	}

	// Kueue suspended the second one 1.5s after the surge started: now go online.
	h.kueuePreemptsOffline("offline-2")
	h.clock = h.clock.Add(1500 * time.Millisecond)
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)
	modes, regs := h.remote.calls()
	if len(modes) != 1 || modes[0] != remotenode.ModeOnline || regs != 1 {
		t.Fatalf("expected one online switch + one gateway registration, got modes=%v regs=%d", modes, regs)
	}
	lease := h.lease()
	if lease.Status.Preemptions != 1 || lease.Status.LastSwitchoverMs != 1500 {
		t.Fatalf("preemptions=%d switchover=%dms, want 1 and 1500ms", lease.Status.Preemptions, lease.Status.LastSwitchoverMs)
	}
	if len(lease.Status.OfflineJobsSuspended) != 2 {
		t.Fatalf("status.offlineJobsSuspended = %v", lease.Status.OfflineJobsSuspended)
	}
	if c := meta.FindStatusCondition(lease.Status.Conditions, ConditionSurgeReady); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "Verifying" {
		t.Fatalf("condition = %+v", c)
	}

	// Idempotent while surging: no extra remote calls, surge Job kept in place, metrics do not move.
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if modes2, regs2 := h.remote.calls(); len(modes2) != 1 || regs2 != 1 {
		t.Fatalf("steady online must be idempotent, got modes=%v regs=%d", modes2, regs2)
	}
	if _, err := h.surgeJob(); err != nil {
		t.Fatalf("surge job must persist while online: %v", err)
	}
	if h.lease().Status.Preemptions != 1 {
		t.Fatalf("preemptions must not grow on idempotent reconcile, got %d", h.lease().Status.Preemptions)
	}
	// Metrics mirror persisted status exactly (regression: an earlier inline counter hit 2 here).
	if got := testutil.ToFloat64(preemptionsGauge.WithLabelValues(testGPUAllocation)); got != 1 {
		t.Fatalf("preemptions gauge = %v, want 1", got)
	}
	if got := testutil.ToFloat64(switchoverGauge.WithLabelValues(testGPUAllocation)); got != 1500 {
		t.Fatalf("switchover gauge = %v, want 1500", got)
	}
}

// TestReconcileSurgeWaitsForOfflinePodsToExit covers the handover window: Kueue has suspended the
// offline Job, but its pod is still terminating and still uses the elastic resource.
func TestReconcileSurgeWaitsForOfflinePodsToExit(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      "offline-1-abcde",
		Namespace: testNamespace,
		Labels:    map[string]string{"hetero.ai/workload": "offline-batch"},
		// Deletion requested by the Job controller, not completed: the kubelet still runs it.
		DeletionTimestamp: &metav1.Time{Time: time.Date(2026, 11, 28, 12, 0, 1, 0, time.UTC)},
	}}
	pod.Status.Phase = corev1.PodRunning
	if err := h.kclient.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}

	if _, err := h.reconcile(); err != nil { // -> Preempting
		t.Fatal(err)
	}
	res, err := h.reconcile()
	if err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhasePreempting)
	if res.RequeueAfter != requeueWhilePreempting {
		t.Fatalf("must keep polling while the pod drains, got %v", res.RequeueAfter)
	}
	if modes, regs := h.remote.calls(); len(modes) != 0 || regs != 0 {
		t.Fatalf("backend must not go online while an offline pod still holds it, got modes=%v regs=%d", modes, regs)
	}
	lease := h.lease()
	if lease.Status.OfflinePodsActive != 1 {
		t.Fatalf("status.offlinePodsActive = %d, want 1", lease.Status.OfflinePodsActive)
	}
	if c := meta.FindStatusCondition(lease.Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "Preempting" || c.Message != "waiting for 1 offline pod(s) to terminate" {
		t.Fatalf("condition = %+v", c)
	}

	// The pod is gone 2s after the surge started: the backend is free, go online.
	if err := h.kclient.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	h.clock = h.clock.Add(2 * time.Second)
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)
	if modes, _ := h.remote.calls(); len(modes) != 1 || modes[0] != remotenode.ModeOnline {
		t.Fatalf("expected exactly one online switch, got %v", modes)
	}
	lease = h.lease()
	if lease.Status.OfflinePodsActive != 0 || lease.Status.LastSwitchoverMs != 2000 {
		t.Fatalf("the pod-exit wait is part of the switchover, got active=%d switchover=%dms", lease.Status.OfflinePodsActive, lease.Status.LastSwitchoverMs)
	}
}

// A finished pod is not using the elastic resource and must not delay the handover.
func TestReconcileSurgeIgnoresFinishedOfflinePods(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed} {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "offline-1-" + strings.ToLower(string(phase)), Namespace: testNamespace,
			Labels: map[string]string{"hetero.ai/workload": "offline-batch"},
		}}
		pod.Status.Phase = phase
		if err := h.kclient.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ { // Offline -> Preempting -> Online
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)
	if lease := h.lease(); lease.Status.OfflinePodsActive != 0 {
		t.Fatalf("finished pods must not count as active, got %d", lease.Status.OfflinePodsActive)
	}
}

func TestReconcileScaleDownReleasesGPUAndDeletesSurgeJob(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", false))
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.kueuePreemptsOffline("offline-1")
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)

	// Kueue leaves no ownerReference on the surge Workload, so it must be deleted explicitly;
	// the offline Workload must be left alone for Kueue to re-admit.
	surgeWL := newWorkload("job-"+testSurgeJobName+"-abcde", map[string]string{kueueJobUIDLabel: "uid-surge"})
	offlineWL := newWorkload("job-offline-1-xyz", map[string]string{kueueJobUIDLabel: "uid-offline"})
	if err := h.kclient.Create(context.Background(), surgeWL); err != nil {
		t.Fatal(err)
	}
	if err := h.kclient.Create(context.Background(), offlineWL); err != nil {
		t.Fatal(err)
	}

	h.setReplicas(1)
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if _, err := h.surgeJob(); !apierrors.IsNotFound(err) {
		t.Fatalf("surge job must be deleted on scale-down so Kueue re-admits offline, err=%v", err)
	}
	if err := h.kclient.Get(context.Background(), client.ObjectKeyFromObject(surgeWL), surgeWL); !apierrors.IsNotFound(err) {
		t.Fatalf("surge Workload must be deleted explicitly (no ownerReference => no GC), err=%v", err)
	}
	if err := h.kclient.Get(context.Background(), client.ObjectKeyFromObject(offlineWL), offlineWL); err != nil {
		t.Fatalf("offline Workload must survive surge release: %v", err)
	}
	modes, _ := h.remote.calls()
	if len(modes) != 2 || modes[0] != remotenode.ModeOnline || modes[1] != remotenode.ModeOffline {
		t.Fatalf("expected online then offline switches, got %v", modes)
	}
	lease := h.lease()
	if lease.Status.Preemptions != 1 || lease.Status.SurgeJobName != "" || len(lease.Status.OfflineJobsSuspended) != 0 {
		t.Fatalf("status after release = %+v", lease.Status)
	}
}

// TestReconcileScaleDownDeletesSurgeWorkloadByJobUID covers the path taken on a real cluster:
// the surge Job has a UID, so the Workload is matched by kueue.x-k8s.io/job-uid rather than by name.
func TestReconcileScaleDownDeletesSurgeWorkloadByJobUID(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", false))
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	job, err := h.surgeJob()
	if err != nil {
		t.Fatal(err)
	}
	job.UID = "uid-surge" // the fake client does not mint UIDs; the API server does
	if err := h.kclient.Update(ctx, job); err != nil {
		t.Fatal(err)
	}

	// The Workload name deliberately does not follow the job-<name>-<hash> scheme.
	surgeWL := newWorkload("workload-arbitrary-name", map[string]string{kueueJobUIDLabel: "uid-surge"})
	// A leftover Workload from an earlier surge of the same Job: its label points at the old UID, and
	// its name does follow the naming scheme, so it must not be caught by either matching rule.
	staleWL := newWorkload("job-"+testSurgeJobName+"-old01", map[string]string{kueueJobUIDLabel: "uid-previous-surge"})
	for _, wl := range []*unstructured.Unstructured{surgeWL, staleWL} {
		if err := h.kclient.Create(ctx, wl); err != nil {
			t.Fatal(err)
		}
	}

	// On Kubernetes >= 1.30 an API delete without an explicit propagation policy leaves the
	// lease-holder pod (and the node's backend capacity) behind. The fake client has no garbage
	// collector, so the cascade is asserted through the policy the reconciler sends.
	h.deletes = nil
	h.setReplicas(1)
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)
	var jobDelete *recordedDelete
	for i := range h.deletes {
		if h.deletes[i].kind == "Job" && h.deletes[i].name == testSurgeJobName {
			jobDelete = &h.deletes[i]
		}
	}
	if jobDelete == nil {
		t.Fatalf("surge Job must be deleted on release, deletes=%+v", h.deletes)
	}
	if !jobDelete.hasPolicy || jobDelete.policy != metav1.DeletePropagationBackground {
		t.Fatalf("surge Job delete must cascade (policy=Background), got %+v", *jobDelete)
	}
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(surgeWL), surgeWL); !apierrors.IsNotFound(err) {
		t.Fatalf("Workload labelled with the surge Job UID must be deleted, err=%v", err)
	}
	// The stale Workload is not matched by the UID-scoped release step, but it names a surge of this
	// lease while the lease is offline, so the offline invariant removes it in the same reconcile.
	// What matters is that the offline Workload above was never touched.
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(staleWL), staleWL); !apierrors.IsNotFound(err) {
		t.Fatalf("a leftover Workload of an earlier surge must not outlive the release, err=%v", err)
	}
	if h.lease().Status.DriftCorrections != 0 {
		t.Fatalf("cascade cleanup is not drift: driftCorrections = %d, want 0", h.lease().Status.DriftCorrections)
	}
}

// newWorkload builds an unstructured Kueue Workload the way the controller sees it (no scheme types).
// Labels must be map[string]any: Unstructured deep copy (fake client tracker) rejects map[string]string.
func newWorkload(name string, labels map[string]string) *unstructured.Unstructured {
	anyLabels := make(map[string]any, len(labels))
	for k, v := range labels {
		anyLabels[k] = v
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": kueueWorkloadGVK.GroupVersion().String(),
		"kind":       kueueWorkloadGVK.Kind,
		"metadata": map[string]any{
			"name":      name,
			"namespace": testNamespace,
			"labels":    anyLabels,
		},
	}}
}

func TestReconcileScaleDownDuringPreemptionCancelsSurge(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", false))
	if _, err := h.reconcile(); err != nil { // Preempting, Kueue has not acted yet
		t.Fatal(err)
	}
	h.setReplicas(1)
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if _, err := h.surgeJob(); !apierrors.IsNotFound(err) {
		t.Fatalf("surge job must be withdrawn when surge is cancelled, err=%v", err)
	}
	if modes, _ := h.remote.calls(); len(modes) != 1 || modes[0] != remotenode.ModeOffline {
		t.Fatalf("expected a single offline switch, got %v", modes)
	}
	if h.lease().Status.Preemptions != 0 {
		t.Fatalf("cancelled surge must not count as a preemption")
	}
}

func TestReconcileOfflineJobTermination(t *testing.T) {
	for _, tc := range []struct {
		name              string
		succeeded, failed int32
		condition         batchv1.JobConditionType
		status            corev1.ConditionStatus
		terminal          bool
	}{
		{"retry gap", 0, 1, "", "", false},
		{"partial parallel completion", 1, 0, "", "", false},
		{"failed false", 0, 1, batchv1.JobFailed, corev1.ConditionFalse, false},
		{"complete unknown", 1, 0, batchv1.JobComplete, corev1.ConditionUnknown, false},
		{"failure target", 0, 1, batchv1.JobFailureTarget, corev1.ConditionTrue, false},
		{"success criteria met", 2, 0, batchv1.JobSuccessCriteriaMet, corev1.ConditionTrue, false},
		{"completed", 2, 0, batchv1.JobComplete, corev1.ConditionTrue, true},
		{"failed", 0, 1, batchv1.JobFailed, corev1.ConditionTrue, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// No active Pods: a retry or the next parallel Pod may still be scheduled.
			job := newOfflineJob("offline", false)
			n := int32(2)
			job.Spec.Parallelism, job.Spec.Completions = &n, &n
			job.Status.Succeeded, job.Status.Failed = tc.succeeded, tc.failed
			if tc.condition != "" {
				job.Status.Conditions = []batchv1.JobCondition{{Type: tc.condition, Status: tc.status}}
			}
			h := newHarness(t, newLease(), newDeployment(2), job, newOfflineJob("offline-idle", true))
			for i := 0; i < 2; i++ {
				if _, err := h.reconcile(); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.terminal {
				h.assertPhase(heterov1.AllocationPhasePreempting)
				if modes, regs := h.remote.calls(); len(modes) != 0 || regs != 0 {
					t.Fatalf("premature activation: modes=%v registrations=%d", modes, regs)
				}
				h.kueuePreemptsOffline(job.Name)
				if _, err := h.reconcile(); err != nil {
					t.Fatal(err)
				}
			}
			h.assertPhase(heterov1.AllocationPhaseOnline)
			if c := meta.FindStatusCondition(h.lease().Status.Conditions, ConditionSurgeReady); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "Verifying" {
				t.Fatalf("condition = %+v", c)
			}
		})
	}
}

func TestReconcileAgentFailureKeepsPreemptingAndReportsCondition(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	h.remote.modeErr = errors.New("dial tcp: i/o timeout")
	// Pass 1: Offline -> Preempting (surge Job submitted). Pass 2: Kueue already suspended offline,
	// so the agent is called and fails.
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	_, err := h.reconcile()
	if err == nil {
		t.Fatalf("expected reconcile error when the agent is unreachable")
	}
	h.assertPhase(heterov1.AllocationPhasePreempting)
	lease := h.lease()
	if c := meta.FindStatusCondition(lease.Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "AgentCallFailed" || c.Status != metav1.ConditionFalse {
		t.Fatalf("condition = %+v", c)
	}
	if lease.Status.Preemptions != 0 {
		t.Fatalf("failed transition must not count as preemption")
	}
	if _, regErr := h.surgeJob(); regErr != nil {
		t.Fatalf("surge job must remain so the retry can complete: %v", regErr)
	}
}

func TestReconcileGatewayFailureDoesNotCountPreemption(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	h.remote.registerErr = errors.New("gateway 503")
	if _, err := h.reconcile(); err != nil { // -> Preempting
		t.Fatal(err)
	}
	if _, err := h.reconcile(); err == nil {
		t.Fatalf("expected reconcile error when gateway registration fails")
	}
	h.assertPhase(heterov1.AllocationPhasePreempting)
	if c := meta.FindStatusCondition(h.lease().Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "GatewayCallFailed" {
		t.Fatalf("condition = %+v", c)
	}
	if h.lease().Status.Preemptions != 0 {
		t.Fatalf("gateway failure must not count as preemption")
	}
}

func TestReconcileRecreatesMissingSurgeJobWhileOnline(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	for i := 0; i < 2; i++ { // Offline -> Preempting -> Online
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)

	job, _ := h.surgeJob()
	if err := h.kclient.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.surgeJob(); err != nil {
		t.Fatalf("surge job must be recreated while replicas still request surge: %v", err)
	}
	h.assertPhase(heterov1.AllocationPhasePreempting)
	if modes, regs := h.remote.calls(); len(modes) != 2 || modes[1] != "offline" || regs != 1 {
		t.Fatalf("lost admission must stop traffic, got modes=%v regs=%d", modes, regs)
	}
}

func TestAdmissionAndGatewayReadback(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2))
	ctx := context.Background()
	step := func(reason string) {
		t.Helper()
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
		if c := meta.FindStatusCondition(h.lease().Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != reason || c.ObservedGeneration != 1 {
			t.Fatal(reason, c)
		}
	}
	h.manualAdmission = true
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	step("PendingAdmission")
	if modes, _ := h.remote.calls(); len(modes) != 0 {
		t.Fatal(modes)
	}
	h.manualAdmission = false
	step("Verifying")
	step("AgentNotReady")
	h.remote.agentReady = true
	h.remote.blocked = true
	step("GatewayNotRoutable")
	if h.lease().Status.ReadyObservedAt != nil {
		t.Fatal("registered but unavailable")
	}
	h.remote.blocked = false
	step("Online")
	w := newWorkload("job-"+testSurgeJobName+"-admit", nil)
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(w), w); err != nil {
		t.Fatal(err)
	}
	w.Object["status"].(map[string]any)["conditions"] = []any{map[string]any{"type": "Admitted", "status": "True"}, map[string]any{"type": "Evicted", "status": "True"}}
	if err := h.kclient.Update(ctx, w); err != nil {
		t.Fatal(err)
	}
	step("AdmissionLost")
	if h.remote.agentMode != "offline" {
		t.Fatal(h.remote.agentMode)
	}
}

func TestDrainBeforeReleaseOrDeletion(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		h := newHarness(t, newLease(), newDeployment(2))
		h.bringOnline()
		h.remote.agentReady = true
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
		if ready := h.lease().Status.AgentReady; ready == nil || !*ready {
			t.Fatal("expected online read-back before drain")
		}
		ctx := context.Background()
		h.remote.inflight = 1
		if deleting {
			if err := h.kclient.Delete(ctx, h.lease()); err != nil {
				t.Fatal(err)
			}
		} else {
			h.setReplicas(1)
		}
		if res, err := h.reconcile(); err != nil || res.RequeueAfter <= 0 {
			t.Fatal(res, err)
		}
		if _, err := h.surgeJob(); err != nil || h.remote.agentMode != "offline" {
			t.Fatal(err, h.remote.agentMode)
		}
		st := h.lease().Status
		cond := meta.FindStatusCondition(st.Conditions, ConditionSurgeReady)
		if st.Phase != heterov1.AllocationPhaseDraining || st.ObservedServingMode != "offline" || st.AgentReady == nil || *st.AgentReady || cond == nil || cond.Reason != "Draining" || cond.Status != metav1.ConditionFalse {
			t.Fatalf("stale drain status: %+v", st)
		}
		h.remote.inflight = 0
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
		if _, err := h.surgeJob(); !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
		if deleting {
			if err := h.kclient.Get(ctx, h.req.NamespacedName, &heterov1.GPUAllocation{}); !apierrors.IsNotFound(err) {
				t.Fatal(err)
			}
		} else {
			h.assertPhase(heterov1.AllocationPhaseOffline)
		}
	}
}

func TestSurgeJobNameAndOfflineLabelParsing(t *testing.T) {
	lease := newLease()
	lease.Spec.OfflineJobLabel = "hetero.ai/workload"
	// Label without a value: MatchingLabels{"hetero.ai/workload": ""} matches nothing; that is a
	// misconfiguration the operator must fix, but it must not panic.
	r := &GPUAllocationReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build(), Scheme: testScheme(t), Remote: &fakeRemote{}}
	pending, suspended, err := r.offlineJobStates(context.Background(), lease)
	if err != nil || len(pending) != 0 || len(suspended) != 0 {
		t.Fatalf("empty label value: pending=%v suspended=%v err=%v", pending, suspended, err)
	}
}

// TestWatchMappings ensures Deployment and Job events are routed back to the owning lease.
func TestWatchMappings(t *testing.T) {
	lease := newLease()
	other := newLease()
	other.Name = "c500-elastic-2"
	other.Spec.LeaseDeployment = "other-lease"
	// The real manager indexes leases by leaseDeployment; replicate that for the mapper under test.
	idx := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(lease, other).
		WithIndex(&heterov1.GPUAllocation{}, ".spec.leaseDeployment", func(obj client.Object) []string {
			return []string{obj.(*heterov1.GPUAllocation).Spec.LeaseDeployment}
		}).
		Build()
	r := &GPUAllocationReconciler{Client: idx, Scheme: testScheme(t), Remote: &fakeRemote{}}

	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "online-capacity", Namespace: testNamespace}}
	reqs := r.leasesForDeployment(context.Background(), dep)
	if len(reqs) != 1 || reqs[0].Name != testGPUAllocation {
		t.Fatalf("deployment mapping = %+v", reqs)
	}

	offline := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: "offline-9", Namespace: testNamespace, Labels: map[string]string{"hetero.ai/workload": "offline-batch"},
	}}
	reqs = r.leasesForJob(context.Background(), offline)
	if len(reqs) != 2 {
		t.Fatalf("an offline Job must enqueue every lease sharing its label, got %+v", reqs)
	}

	surge := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: testSurgeJobName, Namespace: testNamespace, Labels: map[string]string{"hetero.ai/workload": "online-surge"},
	}}
	reqs = r.leasesForJob(context.Background(), surge)
	if len(reqs) != 1 || reqs[0].Name != testGPUAllocation {
		t.Fatalf("surge job mapping = %+v", reqs)
	}

	unrelated := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "unrelated", Namespace: testNamespace}}
	if reqs = r.leasesForJob(context.Background(), unrelated); len(reqs) != 0 {
		t.Fatalf("unrelated job must not enqueue anything, got %+v", reqs)
	}
}

// bringOnline drives Offline -> Preempting -> Online with Kueue having suspended the offline Job.
func (h *harness) bringOnline(offline ...*batchv1.Job) {
	h.t.Helper()
	for i := 0; i < 2; i++ {
		if _, err := h.reconcile(); err != nil {
			h.t.Fatal(err)
		}
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)
}

func drainEvents(h *harness) []string {
	h.t.Helper()
	var out []string
	for {
		select {
		case e := <-h.events.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// An agent restart loses serving_mode (it lives in memory). Read in a steady phase, that must be
// detected and undone instead of silently leaving the backend offline while the lease says Online.
func TestReconcileSteadyOnlineCorrectsAgentDrift(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	h.remote.agentReady = true
	h.bringOnline()
	if _, err := h.reconcile(); err != nil { // first read-back: engine seen ready, short poll ends
		t.Fatal(err)
	}
	drainEvents(h)

	h.remote.agentMode = "offline" // the agent restarted and fell back to its boot mode
	res, err := h.reconcile()
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != resyncInterval {
		t.Fatalf("steady phase must resync, got %v", res.RequeueAfter)
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)
	modes, regs := h.remote.calls()
	if len(modes) != 2 || modes[1] != remotenode.ModeOnline {
		t.Fatalf("expected the online switch to be re-applied once, got %v", modes)
	}
	if regs != 1 {
		t.Fatalf("a serving-mode drift must not touch the gateway registration, got %d registrations", regs)
	}
	lease := h.lease()
	if lease.Status.DriftCorrections != 1 || lease.Status.ObservedServingMode != "offline" {
		t.Fatalf("driftCorrections=%d observedServingMode=%q, want 1 and the pre-correction value", lease.Status.DriftCorrections, lease.Status.ObservedServingMode)
	}
	if c := meta.FindStatusCondition(lease.Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "DriftCorrected" {
		t.Fatalf("condition = %+v", c)
	}
	events := drainEvents(h)
	if len(events) != 1 || !strings.Contains(events[0], "Warning BackendDriftCorrected") || !strings.Contains(events[0], "agent reported serving_mode=offline, re-applied online") {
		t.Fatalf("a drift must be published as one Warning event, got %q", events)
	}
	if got := testutil.ToFloat64(driftCorrectionsGauge.WithLabelValues(testGPUAllocation)); got != 1 {
		t.Fatalf("drift corrections gauge = %v, want 1", got)
	}

	// Nothing left to correct: the counter and the event stream stay still.
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if h.lease().Status.DriftCorrections != 1 || len(drainEvents(h)) != 0 {
		t.Fatalf("a clean resync must not count or publish, corrections=%d", h.lease().Status.DriftCorrections)
	}
}

// The gateway keeps its routing table in memory: after a restart the backend is gone although the
// lease is still Online and the agent is still serving.
func TestReconcileSteadyOnlineRestoresGatewayRegistration(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	h.bringOnline()
	drainEvents(h)

	h.remote.registered = false
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	modes, regs := h.remote.calls()
	if len(modes) != 1 || regs != 2 {
		t.Fatalf("only the registration must be redone, got modes=%v regs=%d", modes, regs)
	}
	if h.lease().Status.DriftCorrections != 1 {
		t.Fatalf("driftCorrections = %d, want 1", h.lease().Status.DriftCorrections)
	}
	events := drainEvents(h)
	if len(events) != 1 || !strings.Contains(events[0], "missing from the gateway routing table") {
		t.Fatalf("events = %q", events)
	}
}

// The mirror image: an agent that boots online (the default for always-on backends) on a backend the
// lease holds Offline has to be put back offline, or the gateway routes to a lent-out backend.
func TestReconcileSteadyOfflineCorrectsAgentDrift(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(1))
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)

	h.remote.agentMode = "online"
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	modes, regs := h.remote.calls()
	if len(modes) != 1 || modes[0] != remotenode.ModeOffline || regs != 0 {
		t.Fatalf("expected one offline correction and no registration, got modes=%v regs=%d", modes, regs)
	}
	if h.lease().Status.DriftCorrections != 1 {
		t.Fatalf("driftCorrections = %d, want 1", h.lease().Status.DriftCorrections)
	}
}

// Unreachable is not drift: there is nothing to compare against, so no correction is attempted
// and no error loop starts, but the condition says the backend is unverified.
func TestReconcileSteadyReportsUnreachableAgent(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(1), newOfflineJob("offline-1", false))
	h.remote.stateErr = errors.New("dial tcp: connection refused")
	res, err := h.reconcile()
	if err != nil {
		t.Fatalf("an unreachable agent must be reported, not returned as an error: %v", err)
	}
	if res.RequeueAfter != resyncInterval {
		t.Fatalf("must look again at the next resync, got %v", res.RequeueAfter)
	}
	if modes, _ := h.remote.calls(); len(modes) != 0 {
		t.Fatalf("nothing to correct against an unreachable agent, got %v", modes)
	}
	lease := h.lease()
	if lease.Status.DriftCorrections != 0 {
		t.Fatalf("unreachable must not count as drift")
	}
	if c := meta.FindStatusCondition(lease.Status.Conditions, ConditionSurgeReady); c == nil || c.Reason != "AgentUnreachable" || c.Status != metav1.ConditionFalse {
		t.Fatalf("condition = %+v", c)
	}
}

// lastReadyMs is the time from the surge request until the agent can actually serve, which
// includes loading the engine; lastSwitchoverMs only covers the control-plane handover.
func TestReconcileOnlineRecordsTimeToReady(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	if _, err := h.reconcile(); err != nil { // -> Preempting
		t.Fatal(err)
	}
	h.clock = h.clock.Add(1500 * time.Millisecond)
	h.remote.agentReady = false // backend is online, the engine is still loading
	res, err := h.reconcile()
	if err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)
	if res.RequeueAfter != resyncAfterTransition {
		t.Fatalf("going online must schedule the first read-back, got %v", res.RequeueAfter)
	}
	if res, err := h.reconcile(); err != nil || res.RequeueAfter != resyncAfterTransition {
		t.Fatalf("the first read-back after a switch must follow soon, res=%+v err=%v", res, err)
	}
	lease := h.lease()
	if lease.Status.LastSwitchoverMs != 1500 || lease.Status.LastReadyMs != 0 || lease.Status.AgentReady == nil || *lease.Status.AgentReady {
		t.Fatalf("switchover=%d readyMs=%d agentReady=%v, want 1500 / 0 / false", lease.Status.LastSwitchoverMs, lease.Status.LastReadyMs, lease.Status.AgentReady)
	}

	h.clock = h.clock.Add(8 * time.Second)
	h.remote.agentReady = true
	res, err = h.reconcile()
	if err != nil {
		t.Fatal(err)
	}
	lease = h.lease()
	if lease.Status.LastReadyMs != 9500 || lease.Status.LastSwitchoverMs != 1500 {
		t.Fatalf("readyMs=%d switchoverMs=%d, want 9500 / 1500", lease.Status.LastReadyMs, lease.Status.LastSwitchoverMs)
	}
	if res.RequeueAfter != resyncAfterTransition {
		t.Fatalf("the reconcile that observes readiness was itself scheduled by the short poll, got %v", res.RequeueAfter)
	}
	// Engine loaded: from here on the normal resync instead of the short poll.
	if res, err = h.reconcile(); err != nil || res.RequeueAfter != resyncInterval {
		t.Fatalf("a ready backend must stop the short poll, res=%+v err=%v", res, err)
	}

	// A new surge resets the readiness clock; the stale value must not survive.
	h.setReplicas(1)
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.setReplicas(2)
	if _, err := h.reconcile(); err != nil { // -> Preempting
		t.Fatal(err)
	}
	if got := h.lease().Status.LastReadyMs; got != 0 {
		t.Fatalf("a new surge must reset lastReadyMs, got %d", got)
	}
}

// An online backend whose engine never comes up must not stay on the short poll forever.
func TestReconcileReadinessProbeFallsBackToResync(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	h.bringOnline()
	for i := 0; i < 3; i++ {
		if res, err := h.reconcile(); err != nil || res.RequeueAfter != resyncAfterTransition {
			t.Fatalf("inside the probe window the read-back must be short, res=%+v err=%v", res, err)
		}
	}
	h.clock = h.clock.Add(readinessProbeWindow + time.Second)
	if res, err := h.reconcile(); err != nil || res.RequeueAfter != resyncInterval {
		t.Fatalf("past the probe window the read-back must fall back to the resync, res=%+v err=%v", res, err)
	}
	if h.lease().Status.ReadyObservedAt != nil {
		t.Fatalf("the agent was never ready, readyObservedAt must stay unset")
	}
}

// A surge Workload or pod that outlived its Job (controller crashed between the delete steps)
// holds the quota or the backend, and no transition looks at it once the lease is Offline.
func TestReconcileSteadyOfflineRemovesLeftoverSurgeObjects(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, newLease(), newDeployment(1), newOfflineJob("offline-1", true))
	orphanWL := newWorkload("job-"+testSurgeJobName+"-04d7f", map[string]string{kueueJobUIDLabel: "uid-of-a-deleted-job"})
	offlineWL := newWorkload("job-offline-1-xyz", map[string]string{kueueJobUIDLabel: "uid-offline"})
	orphanPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: testSurgeJobName + "-g9nc5", Namespace: testNamespace, Labels: map[string]string{surgeJobLabel: surgeJobValue},
	}}
	// A surge pod whose deletion is already under way (deletionTimestamp set, still on the node).
	terminatingPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: testSurgeJobName + "-h7k2m", Namespace: testNamespace, Labels: map[string]string{surgeJobLabel: surgeJobValue},
		DeletionTimestamp: &metav1.Time{Time: time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)},
		Finalizers:        []string{"kubernetes.io/podDeletion"}, // what keeps a terminating pod visible
	}}
	otherPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "other-surge-abcde", Namespace: testNamespace, Labels: map[string]string{surgeJobLabel: surgeJobValue}}}
	for _, o := range []client.Object{orphanWL, offlineWL, orphanPod, terminatingPod, otherPod} {
		if err := h.kclient.Create(ctx, o); err != nil {
			t.Fatalf("create %T: %v", o, err)
		}
	}

	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(orphanWL), orphanWL); !apierrors.IsNotFound(err) {
		t.Fatalf("leftover surge Workload must be removed, err=%v", err)
	}
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(orphanPod), orphanPod); !apierrors.IsNotFound(err) {
		t.Fatalf("leftover surge pod must be removed, err=%v", err)
	}
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(otherPod), otherPod); err != nil {
		t.Fatal(err)
	}
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(offlineWL), offlineWL); err != nil {
		t.Fatalf("the offline Workload must survive, err=%v", err)
	}
	lease := h.lease()
	if lease.Status.DriftCorrections != 0 {
		t.Fatalf("cleanup is not drift: driftCorrections = %d, want 0", lease.Status.DriftCorrections)
	}
	if events := drainEvents(h); len(events) != 1 || !strings.Contains(events[0], "SurgeObjectsCleaned") || !strings.Contains(events[0], "left behind while the backend is offline") || strings.Contains(events[0], "BackendDriftCorrected") {
		t.Fatalf("cleanup must be published as a normal cleanup event, not drift, events = %q", events)
	}
	if modes, _ := h.remote.calls(); len(modes) != 0 {
		t.Fatalf("cleanup must not touch the agent, got %v", modes)
	}

	// The terminating pod is left to the kubelet and not counted again on later resyncs
	// (observed on the cluster: a second "removed 1 surge object" event 10s after the first).
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(terminatingPod), terminatingPod); err != nil {
		t.Fatalf("a pod that is already being deleted must not be touched, err=%v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
	}
	if h.lease().Status.DriftCorrections != 0 || len(drainEvents(h)) != 0 {
		t.Fatalf("a clean resync must not count or publish")
	}
}

// A release deletes the surge Job with Background propagation, so its pod/Workload can still be
// visible on the next resync. Removing those leftovers is normal cascade cleanup, not drift:
// driftCorrections only counts agent/gateway read-backs that disagree with the lease. Observed on
// the cluster as "no drift correction in the normal flow: want 16, got 17" (rerun2.log:83).
func TestReconcileReleaseCleanupIsNotDrift(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", true))
	h.bringOnline()
	drainEvents(h)
	base := h.lease().Status.DriftCorrections

	h.setReplicas(1)
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if got := h.lease().Status.DriftCorrections; got != base {
		t.Fatalf("a clean release must not count as drift: driftCorrections = %d, want %d", got, base)
	}
	drainEvents(h)

	// The Background cascade is still in flight: a surge pod outlived its Job.
	leftover := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: testSurgeJobName + "-c1x9k", Namespace: testNamespace,
		Labels: map[string]string{surgeJobLabel: surgeJobValue},
	}}
	if err := h.kclient.Create(ctx, leftover); err != nil {
		t.Fatal(err)
	}
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(leftover), leftover); !apierrors.IsNotFound(err) {
		t.Fatalf("the leftover surge pod must still be cleaned up, err=%v", err)
	}
	if got := h.lease().Status.DriftCorrections; got != base {
		t.Fatalf("cleaning up release leftovers must not count as drift: got %d, want %d", got, base)
	}
	if events := drainEvents(h); len(events) != 1 || !strings.Contains(events[0], "SurgeObjectsCleaned") || strings.Contains(events[0], "BackendDriftCorrected") {
		t.Fatalf("cleanup must not be published as a drift event, events = %q", events)
	}

	// An actual read-back mismatch still has to be counted.
	h.remote.agentMode = "online"
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if got := h.lease().Status.DriftCorrections; got != base+1 {
		t.Fatalf("injected agent drift must still count: got %d, want %d", got, base+1)
	}
}

// A zero-valued status field must survive JSON serialization. The controller writes status
// with client.MergeFrom(orig) (a JSON merge patch); with omitempty the key disappeared
// whenever it was zero, so offlinePodsActive could never be read back from the CR and the
// E2E assertion had to guess "absent means 0". This test guards the serialization contract
// that the fake-client based tests cannot see (they read the Go struct directly).
func TestGPUAllocationStatusSerializesZeroOfflinePodsActive(t *testing.T) {
	raw, err := json.Marshal(heterov1.GPUAllocationStatus{Phase: heterov1.AllocationPhaseOffline})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	got, ok := fields["offlinePodsActive"]
	if !ok {
		t.Fatalf("offlinePodsActive is missing from a zero-valued status JSON: %s", raw)
	}
	if string(got) != "0" {
		t.Fatalf("offlinePodsActive = %s, want 0", got)
	}
}

func TestReconcileRepeatedOnlineScaleIdempotency(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2))
	h.reconcile() // Offline -> Preempting
	h.reconcile() // Preempting -> Online (no offline jobs)

	if got := h.lease().Status.Phase; got != heterov1.AllocationPhaseOnline {
		t.Fatalf("phase = %s, want Online", got)
	}
	if got := h.lease().Status.Preemptions; got != 1 {
		t.Fatalf("preemptions = %d, want 1", got)
	}

	// Reconciling repeatedly while already Online must remain idempotent and not double-count.
	for i := 0; i < 3; i++ {
		h.reconcile()
	}
	if got := h.lease().Status.Preemptions; got != 1 {
		t.Fatalf("preemptions after repeated online reconciles = %d, want 1", got)
	}
	if got := h.lease().Status.DriftCorrections; got != 0 {
		t.Fatalf("driftCorrections = %d, want 0", got)
	}
}

func TestReconcileScaleDownAgentFailureKeepsPhaseOnline(t *testing.T) {
	h := newHarness(t, newLease(), newDeployment(2))
	h.reconcile() // Offline -> Preempting
	h.reconcile() // Preempting -> Online
	if got := h.lease().Status.Phase; got != heterov1.AllocationPhaseOnline {
		t.Fatalf("phase = %s, want Online", got)
	}

	// Scale down to 1 while the agent fails SetServingMode(offline).
	h.setReplicas(1)
	h.remote.modeErr = errors.New("agent unreachable")
	if _, err := h.reconciler().Reconcile(context.Background(), h.req); err == nil {
		t.Fatal("expected reconcile error when SetServingMode(offline) fails")
	}
	if got := h.lease().Status.Phase; got != heterov1.AllocationPhaseOnline {
		t.Fatalf("phase must stay Online on drain failure so next reconcile retries, got %s", got)
	}

	// Once agent recovers, the next reconcile completes the scale-down to Offline.
	h.remote.modeErr = nil
	h.reconcile()
	if got := h.lease().Status.Phase; got != heterov1.AllocationPhaseOffline {
		t.Fatalf("phase after recovery = %s, want Offline", got)
	}
}

func TestRestartAfterRemoteSwitchAndStatusConflict(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", false))
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	h.kueuePreemptsOffline("offline-1")
	// 旧版本可能只写入阶段，没有保存扩容开始时间。
	lease := h.lease()
	lease.Status.SurgeRequestedAt = nil
	lease.Status.LastSwitchoverMs = 123
	lease.Status.LastReadyMs = 321
	if err := h.kclient.Status().Update(ctx, lease); err != nil {
		t.Fatal(err)
	}
	r := h.reconciler()
	r.Client = interceptor.NewClient(h.kclient.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(_ context.Context, _ client.Client, sub string, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
			if sub != "status" || obj.(*heterov1.GPUAllocation).Status.Phase != heterov1.AllocationPhaseOnline {
				t.Fatal(sub, obj)
			}
			return apierrors.NewConflict(heterov1.GroupVersion.WithResource("gpuallocations").GroupResource(), obj.GetName(), errors.New("status changed"))
		},
	})
	if _, err := r.Reconcile(ctx, h.req); !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict, got %v", err)
	}
	h.assertPhase(heterov1.AllocationPhasePreempting)
	if modes, regs := h.remote.calls(); len(modes) != 1 || regs != 1 {
		t.Fatal(modes, regs)
	}
	if n := testutil.ToFloat64(onlineBackendsGauge.WithLabelValues(testGPUAllocation)); n != 1 {
		t.Fatal(n)
	}
	// 每次重新构造控制器，仅保留 API 对象和远端状态。
	h.remote.agentReady = true
	for i := 0; i < 3; i++ {
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
	}
	h.assertPhase(heterov1.AllocationPhaseOnline)
	status := h.lease().Status
	if status.Preemptions != 1 || status.LastSwitchoverMs != 0 || status.LastReadyMs != 0 || status.ReadyObservedAt == nil {
		t.Fatal(status)
	}
	var jobs batchv1.JobList
	if err := h.kclient.List(ctx, &jobs, client.MatchingLabels{surgeJobLabel: surgeJobValue}); err != nil || len(jobs.Items) != 1 {
		t.Fatal(err, len(jobs.Items))
	}
}

func TestCancelAfterRestartPreservesReplacementJob(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, newLease(), newDeployment(2), newOfflineJob("offline-1", false))
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	job, err := h.surgeJob()
	if err != nil {
		t.Fatal(err)
	}
	job.UID = "first"
	if err := h.kclient.Update(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if h.lease().Status.SurgeJobUID != "first" {
		t.Fatal(h.lease().Status)
	}
	h.setReplicas(1)
	if err := h.kclient.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	replacement := h.reconciler().surgeJob(h.lease())
	replacement.UID = "second"
	old := newWorkload("job-"+testSurgeJobName+"-first", map[string]string{kueueJobUIDLabel: "first"})
	current := newWorkload("job-"+testSurgeJobName+"-second", map[string]string{kueueJobUIDLabel: "second"})
	for _, obj := range []client.Object{replacement, old, current} {
		if err := h.kclient.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if _, err := h.reconcile(); err != nil {
			t.Fatal(err)
		}
	}
	h.assertPhase(heterov1.AllocationPhaseOffline)
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(old), old); !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(current), current); err != nil {
		t.Fatal(err)
	}
	if got, err := h.surgeJob(); err != nil || got.UID != "second" {
		t.Fatal(got, err)
	}
}
