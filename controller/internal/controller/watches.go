package controller

import (
	"context"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
)

// SetupWithManager wires watches: the lease itself, its lease Deployment, and Jobs in its namespace.
func (r *GPUAllocationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.AllocationReader = mgr.GetAPIReader()
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &heterov1.GPUAllocation{}, ".spec.leaseDeployment", func(obj client.Object) []string {
		return []string{obj.(*heterov1.GPUAllocation).Spec.LeaseDeployment}
	}); err != nil {
		return err
	}
	wl := &unstructured.Unstructured{}
	wl.SetGroupVersionKind(kueueWorkloadGVK)
	return ctrl.NewControllerManagedBy(mgr).
		For(&heterov1.GPUAllocation{}).
		Watches(&appsv1.Deployment{}, handler.EnqueueRequestsFromMapFunc(r.leasesForDeployment)).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(r.leasesForJob)).
		Watches(wl, handler.EnqueueRequestsFromMapFunc(r.leasesForJob)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.leasesForJob)).
		Complete(r)
}

func (r *GPUAllocationReconciler) leasesForDeployment(ctx context.Context, obj client.Object) []reconcile.Request {
	var leases heterov1.GPUAllocationList
	if err := r.List(ctx, &leases, client.InNamespace(obj.GetNamespace()), client.MatchingFields{".spec.leaseDeployment": obj.GetName()}); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(leases.Items))
	for i := range leases.Items {
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: leases.Items[i].Namespace, Name: leases.Items[i].Name}})
	}
	return out
}

// leasesForJob enqueues the lease that owns the surge Job, or every lease whose offline label matches.
func (r *GPUAllocationReconciler) leasesForJob(ctx context.Context, obj client.Object) []reconcile.Request {
	var leases heterov1.GPUAllocationList
	if err := r.List(ctx, &leases, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(leases.Items))
	for i := range leases.Items {
		lease := &leases.Items[i]
		key, value, _ := strings.Cut(lease.Spec.OfflineJobLabel, "=")
		uid := obj.GetLabels()[kueueJobUIDLabel]
		if (uid != "" && uid == lease.Status.SurgeJobUID) || obj.GetName() == surgeJobName(lease) || obj.GetLabels()[key] == value {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: lease.Namespace, Name: lease.Name}})
		}
	}
	return out
}
