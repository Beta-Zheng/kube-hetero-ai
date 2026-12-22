package controller

import (
	"context"
	"errors"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const cleanupFinalizer = "hetero.ai/gpuallocation-cleanup"

var errDraining = errors.New("backend drain pending")

// 同名 Job 可被重建。只接受当前 UID 唯一对应的、未被撤销的准入记录。
func (r *GPUAllocationReconciler) admitted(ctx context.Context, l *heterov1.GPUAllocation) (bool, error) {
	defer measureStage("admission")()
	var job batchv1.Job
	err := r.live().Get(ctx, client.ObjectKey{Namespace: l.Namespace, Name: surgeJobName(l)}, &job)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if job.UID == "" || string(job.UID) != l.Status.SurgeJobUID || !metav1.IsControlledBy(&job, l) {
		return false, nil
	}
	return r.jobAdmitted(ctx, l, &job)
}

func (r *GPUAllocationReconciler) jobAdmitted(ctx context.Context, l *heterov1.GPUAllocation, job *batchv1.Job) (bool, error) {
	if job.UID == "" || job.DeletionTimestamp != nil || job.Spec.Suspend == nil || *job.Spec.Suspend {
		return false, nil
	}
	if jobFinished(job) {
		return false, nil
	}
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kueueWorkloadListGVK)
	if err := r.live().List(ctx, list, client.InNamespace(l.Namespace), client.MatchingLabels{kueueJobUIDLabel: string(job.UID)}); err != nil {
		return false, err
	}
	if len(list.Items) != 1 || list.Items[0].GetDeletionTimestamp() != nil {
		return false, nil
	}
	w := list.Items[0].Object
	if uuid := l.Spec.Node.DeviceUUID; uuid != "" {
		if !requestsDevice(job.Spec.Template.Spec, l.Spec.GPUResource) || l.Spec.GPUResource != deviceResource(uuid) || job.Labels[kueueQueueLabel] != l.Spec.QueueName || !assignedDevice(w, l.Spec.GPUResource) {
			return false, nil
		}
	}
	active, found, err := unstructured.NestedBool(w, "spec", "active")
	if err != nil || (found && !active) {
		return false, err
	}
	queue, _, err := unstructured.NestedString(w, "spec", "queueName")
	if err != nil || queue != l.Spec.QueueName {
		return false, err
	}
	cluster, _, err := unstructured.NestedString(w, "status", "admission", "clusterQueue")
	if err != nil || cluster == "" {
		return false, err
	}
	conditions, _, err := unstructured.NestedSlice(w, "status", "conditions")
	if err != nil {
		return false, err
	}
	admitted := false
	for _, item := range conditions {
		c, ok := item.(map[string]any)
		if !ok {
			return false, nil
		}
		switch c["type"] {
		case "Admitted":
			admitted = c["status"] == "True"
		case "Evicted", "Finished", "DeactivationTarget":
			if c["status"] == "True" {
				return false, nil
			}
		case "QuotaReserved":
			if c["status"] != "True" {
				return false, nil
			}
		}
	}
	return admitted, nil
}
