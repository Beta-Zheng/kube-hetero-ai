package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func deviceResource(uuid string) string { return "hetero.ai/" + strings.ToLower(uuid) }

func (r *GPUAllocationReconciler) live() client.Reader {
	if r.AllocationReader != nil {
		return r.AllocationReader
	}
	return r.Client
}

func (r *GPUAllocationReconciler) selected(ctx context.Context, l *heterov1.GPUAllocation, demand int64) (bool, error) {
	var all heterov1.GPUAllocationList
	if err := r.live().List(ctx, &all, client.InNamespace(l.Namespace)); err != nil {
		return false, err
	}
	threshold := func(v int32) int32 {
		if v == 0 {
			return defaultSurgeReplicas
		}
		return v
	}
	pool := []heterov1.GPUAllocation{}
	for _, x := range all.Items {
		if x.DeletionTimestamp != nil || x.Spec.LeaseDeployment != l.Spec.LeaseDeployment || x.Spec.CapacityUnits <= 0 {
			continue
		}
		if threshold(x.Spec.SurgeReplicas) != threshold(l.Spec.SurgeReplicas) {
			return false, fmt.Errorf("inconsistent capacity pool threshold")
		}
		pool = append(pool, x)
	}
	return chooseCapacity(pool, demand, l.Name), nil
}

func chooseCapacity(pool []heterov1.GPUAllocation, demand int64, name string) bool {
	// Keep existing work first. Rank cold starts by measured milliseconds per capacity unit.
	rank := func(x heterov1.GPUAllocation) int {
		switch x.Status.Phase {
		case heterov1.AllocationPhaseOnline:
			return 0
		case heterov1.AllocationPhasePreempting:
			return 1
		}
		if x.Status.LastReadyMs > 0 {
			return 2
		}
		return 3
	}
	sort.Slice(pool, func(i, j int) bool {
		a, b := pool[i], pool[j]
		if rank(a) != rank(b) {
			return rank(a) < rank(b)
		}
		if rank(a) == 2 {
			ca, cb := float64(a.Status.LastReadyMs)/float64(a.Spec.CapacityUnits), float64(b.Status.LastReadyMs)/float64(b.Spec.CapacityUnits)
			if ca != cb {
				return ca < cb
			}
		}
		if a.Spec.CapacityUnits != b.Spec.CapacityUnits {
			return a.Spec.CapacityUnits > b.Spec.CapacityUnits
		}
		return a.Name < b.Name
	})
	for _, x := range pool {
		if demand <= 0 {
			break
		}
		if x.Name == name {
			return true
		}
		demand -= int64(x.Spec.CapacityUnits)
	}
	return false
}

func requestsDevice(p corev1.PodSpec, res string) bool {
	if len(p.Containers) != 1 {
		return false
	}
	c := p.Containers[0]
	req, lim := c.Resources.Requests[corev1.ResourceName(res)], c.Resources.Limits[corev1.ResourceName(res)]
	return req.String() == "1" && lim.String() == "1"
}

func assignedDevice(w map[string]any, res string) bool {
	sets, ok, err := unstructured.NestedSlice(w, "status", "admission", "podSetAssignments")
	if !ok || err != nil || len(sets) != 1 {
		return false
	}
	s, ok := sets[0].(map[string]any)
	if !ok {
		return false
	}
	quantity, _, _ := unstructured.NestedString(s, "resourceUsage", res)
	flavor, _, _ := unstructured.NestedString(s, "flavors", res)
	return quantity == "1" && flavor != ""
}

func (r *GPUAllocationReconciler) batchPod(ctx context.Context, l *heterov1.GPUAllocation) (string, error) {
	if err := r.checkDevice(ctx, l); err != nil {
		return "", err
	}
	key, val, _ := strings.Cut(l.Spec.OfflineJobLabel, "=")
	var pods corev1.PodList
	if err := r.live().List(ctx, &pods, client.InNamespace(l.Namespace), client.MatchingLabels{key: val}); err != nil {
		return "", err
	}
	var uid string
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
			continue
		}
		owner := metav1.GetControllerOf(p)
		if !requestsDevice(p.Spec, l.Spec.GPUResource) || owner == nil || owner.Kind != "Job" || p.UID == "" {
			return "", fmt.Errorf("unbound batch pod")
		}
		var j batchv1.Job
		if err := r.live().Get(ctx, client.ObjectKey{Namespace: l.Namespace, Name: owner.Name}, &j); err != nil {
			return "", err
		}
		if j.UID != owner.UID || j.Labels[key] != val || uid != "" {
			return "", fmt.Errorf("ambiguous batch ownership")
		}
		ok, err := r.jobAdmitted(ctx, l, &j)
		if err != nil || !ok {
			return "", err
		}
		uid = string(p.UID)
	}
	return uid, nil
}
