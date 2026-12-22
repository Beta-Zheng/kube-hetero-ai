package controller

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestCapacityOrder(t *testing.T) {
	a, b := newLease(), newLease()
	a.Name = "a"
	b.Name = "b"
	a.Spec.CapacityUnits = 2
	b.Spec.CapacityUnits = 5
	a.Status.LastReadyMs = 10
	b.Status.LastReadyMs = 30
	pool := []heterov1.GPUAllocation{*b, *a}
	if !chooseCapacity(pool, 2, "a") || chooseCapacity(pool, 2, "b") || !chooseCapacity(pool, 3, "b") || chooseCapacity(pool, 0, "a") {
		t.Fatal("wrong normalized cost or demand")
	}
	b.Status.Phase = heterov1.AllocationPhaseOnline
	if chooseCapacity([]heterov1.GPUAllocation{*a, *b}, 4, "a") {
		t.Fatal("discarded ready capacity")
	}
}

func TestDeviceAdmission(t *testing.T) {
	w := map[string]any{}
	res := deviceResource(gpuUUID)
	for _, q := range []string{"0", "1", "2"} {
		if err := unstructured.SetNestedSlice(w, []any{map[string]any{"resourceUsage": map[string]any{res: q}, "flavors": map[string]any{res: "gpu"}}}, "status", "admission", "podSetAssignments"); err != nil {
			t.Fatal(err)
		}
		if assignedDevice(w, res) != (q == "1") || assignedDevice(w, "hetero.ai/other") {
			t.Fatal("invalid quota accepted")
		}
	}
	l := newLease()
	l.Spec.Node.DeviceUUID = gpuUUID
	if newHarness(t, l).reconciler().checkDevice(context.Background(), l) == nil {
		t.Fatal("generic resource accepted")
	}
}

// REQUIRES_CLUSTER. No node capacity is patched. Kueue admits the Jobs but their Pods stay Pending.
func TestLiveDeviceQueue(t *testing.T) {
	if os.Getenv("KHA_TEST_DEVICE_QUEUE") != "isolated" {
		t.Skip("REQUIRES_CLUSTER")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	scheme := testScheme(t)
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	must(err)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "kha-binding-"}}
	must(c.Create(ctx, ns))
	cleanup := func(o client.Object) {
		t.Cleanup(func() {
			cx, done := context.WithTimeout(context.Background(), 10*time.Second)
			defer done()
			if err := client.IgnoreNotFound(c.Delete(cx, o)); err != nil {
				t.Error(err)
			}
		})
	}
	cleanup(ns)
	t.Log("namespace", ns.Name)
	l := newLease()
	l.Namespace = ns.Name
	l.Generation = 0
	l.Spec.Node.DeviceUUID = gpuUUID
	l.Spec.GPUResource = deviceResource(gpuUUID)
	l.Spec.Node.AgentURL = "http://mock.invalid:8000"
	l.Spec.Node.Registration.URL = l.Spec.Node.AgentURL
	l.Spec.QueueName = ns.Name
	create := func(kind, namespace, spec string) *unstructured.Unstructured {
		var s map[string]any
		must(json.Unmarshal([]byte(spec), &s))
		o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta1", "kind": kind, "spec": s}}
		o.SetName(ns.Name)
		o.SetNamespace(namespace)
		must(c.Create(ctx, o))
		return o
	}
	cq := create("ClusterQueue", "", strings.NewReplacer("NAMESPACE", ns.Name, "RESOURCE", l.Spec.GPUResource).Replace(`{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"NAMESPACE"}},"preemption":{"withinClusterQueue":"LowerPriority"},"resourceGroups":[{"coveredResources":["cpu","memory","pods","RESOURCE"],"flavors":[{"name":"flavor-elastic-gpu","resources":[{"name":"cpu","nominalQuota":"1"},{"name":"memory","nominalQuota":"1Gi"},{"name":"pods","nominalQuota":"4"},{"name":"RESOURCE","nominalQuota":"1"}]}]}]}`))
	cleanup(cq)
	create("LocalQueue", ns.Name, `{"clusterQueue":"`+ns.Name+`"}`)
	must(c.Create(ctx, l))
	n := 0
	m := &engineRemote{fakeRemote: &fakeRemote{}, state: remotenode.BackendState{EngineState: remotenode.EngineState{DeviceUUID: gpuUUID, Allocation: ns.Name + "/" + l.Name, Revision: "one", Phase: "Idle"}, ReadyReported: true, Inflight: &n, ServingMode: "offline"}}
	r := &GPUAllocationReconciler{Client: c, Scheme: scheme, Remote: m}
	offline := r.surgeJob(l)
	offline.Name = "batch"
	offline.Labels = map[string]string{"hetero.ai/workload": "offline-batch", kueueQueueLabel: ns.Name, kueuePriorityClassLabel: "offline-batch-low"}
	offline.Spec.Template.Labels = offline.Labels
	must(c.Create(ctx, offline))
	wait := func(label string, fn func() bool) {
		t.Helper()
		for ctx.Err() == nil {
			if fn() {
				t.Log(label)
				return
			}
			time.Sleep(time.Second)
		}
		t.Fatal(label, ctx.Err())
	}
	admitted := func() bool {
		var job batchv1.Job
		must(c.Get(ctx, client.ObjectKeyFromObject(offline), &job))
		ok, e := r.jobAdmitted(ctx, l, &job)
		must(e)
		return ok
	}
	wait("batch admitted", admitted)
	_, _, err = r.beginSurge(ctx, l)
	must(err)
	wait("batch suspended and device admitted", func() bool { ok, e := r.admitted(ctx, l); must(e); return ok && !admitted() })
	ghost := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "draining", Namespace: ns.Name, Labels: map[string]string{"hetero.ai/workload": "offline-batch"}}, Spec: corev1.PodSpec{SchedulerName: "kha-no-scheduler", Containers: []corev1.Container{{Name: "pending", Image: "registry.k8s.io/pause:3.10"}}}}
	must(c.Create(ctx, ghost))
	_, _, err = r.completeSurge(ctx, l)
	must(err)
	if l.Status.OfflinePodsActive == 0 || m.lastMode == "online" {
		t.Fatal("ignored active offline pod")
	}
	t.Log("blocked while offline pod exists")
	must(c.Delete(ctx, ghost))
	m.state.Phase = "Ready"
	wait("online", func() bool {
		_, _, e := r.completeSurge(ctx, l)
		must(e)
		return l.Status.Phase == heterov1.AllocationPhaseOnline
	})
	m.state.Phase = "Released"
	m.state.UsedMiB = &l.Status.LastReadyMs
	m.state.IdleMaxMiB = &l.Status.LastReadyMs
	must(r.endSurge(ctx, l))
	wait("batch re-admitted", admitted)
}

func TestPodAdmissionFence(t *testing.T) {
	l := newLease()
	l.Spec.Node.DeviceUUID = gpuUUID
	l.Spec.GPUResource = deviceResource(gpuUUID)
	l.Spec.BatchEngine = true
	j := newOfflineJob("worker", false)
	j.UID = "job"
	j.Labels[kueueQueueLabel] = l.Spec.QueueName
	j.Spec.Template.Spec = (&GPUAllocationReconciler{}).surgeJob(l).Spec.Template.Spec
	controller := true
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: l.Namespace, UID: "first", Labels: j.Labels, OwnerReferences: []metav1.OwnerReference{{Name: j.Name, Kind: "Job", UID: j.UID, Controller: &controller}}}, Spec: j.Spec.Template.Spec, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	w := newWorkload("offline", map[string]string{kueueJobUIDLabel: string(j.UID)})
	w.Object["spec"] = map[string]any{"queueName": testQueue}
	w.Object["status"] = map[string]any{"admission": map[string]any{"clusterQueue": "isolated", "podSetAssignments": []any{map[string]any{"resourceUsage": map[string]any{l.Spec.GPUResource: "1"}, "flavors": map[string]any{l.Spec.GPUResource: "gpu"}}}}, "conditions": []any{map[string]any{"type": "Admitted", "status": "True"}}}
	h := newHarness(t, l, j, p, w)
	r := h.reconciler()
	ctx := context.Background()
	if pod, e := r.batchPod(ctx, l); e != nil || pod != "first" {
		t.Fatalf("valid pod rejected %s %v", pod, e)
	}
	p2 := p.DeepCopy()
	p2.Name = "second"
	p2.UID = "second"
	p2.ResourceVersion = ""
	if err := h.kclient.Create(ctx, p2); err != nil {
		t.Fatal(err)
	}
	if pod, e := r.batchPod(ctx, l); e == nil || pod != "" {
		t.Fatal("simultaneous pods accepted")
	}
	if err := h.kclient.Delete(ctx, p2); err != nil {
		t.Fatal(err)
	}
	if err := h.kclient.Get(ctx, client.ObjectKeyFromObject(j), j); err != nil {
		t.Fatal(err)
	}
	j.Spec.Suspend = &controller
	if err := h.kclient.Update(ctx, j); err != nil {
		t.Fatal(err)
	}
	if pod, e := r.batchPod(ctx, l); e != nil || pod != "" {
		t.Fatal("suspended job accepted")
	}
}

func TestCapacityDeployment(t *testing.T) {
	a, b := newLease(), newLease()
	b.Name = "b"
	a.Spec.CapacityUnits = 1
	b.Spec.CapacityUnits = 2
	b.Status.LastReadyMs = 100
	a.Status.LastReadyMs = 200
	h := newHarness(t, a, b, newDeployment(3))
	r := h.reconciler()
	if x, e := r.surgeRequested(context.Background(), a); e != nil || x {
		t.Fatal("unneeded surge", e)
	}
	if x, e := r.surgeRequested(context.Background(), b); e != nil || !x {
		t.Fatal("missing surge", e)
	}
	h.setReplicas(4)
	if x, e := r.surgeRequested(context.Background(), a); e != nil || !x {
		t.Fatal("second device not selected", e)
	}
}
