package controller

import (
	"context"
	"fmt"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
)

// Kueue Workload access is done unstructured so the controller does not need the kueue module.
var (
	kueueWorkloadGVK     = schema.GroupVersionKind{Group: "kueue.x-k8s.io", Version: "v1beta1", Kind: "Workload"}
	kueueWorkloadListGVK = schema.GroupVersionKind{Group: "kueue.x-k8s.io", Version: "v1beta1", Kind: "WorkloadList"}

	// kueueJobUIDLabel is stamped by Kueue on every Workload it creates for a Job.
	kueueJobUIDLabel = "kueue.x-k8s.io/job-uid"
)

// deleteSurge removes the surge Job together with its lease-holder pod, and its Kueue Workload.
//
// Kueue does not set an ownerReference on the Workload of a Job that is already owned by
// another controller (this GPUAllocation), so deleting the Job alone leaves an admitted Workload
// holding the elastic GPU quota and the offline workload is never re-admitted. Observed on the
// cluster: offline Job stayed suspended for minutes after the surge Job was gone.
// The Job is deleted first so Kueue's job controller does not recreate the Workload in between.
//
// The propagation policy must be explicit: an API-side delete that omits it (kubectl's default
// differs) preserves child pods on Kubernetes >= 1.30. Observed on the cluster: the surge pod kept
// Running after its Job was deleted and held one hetero.ai/elastic-gpu of node capacity.
func (r *GPUAllocationReconciler) deleteSurge(ctx context.Context, lease *heterov1.GPUAllocation) error {
	defer measureStage("cleanup")()
	name := surgeJobName(lease)
	var job batchv1.Job
	jobUID := lease.Status.SurgeJobUID
	err := r.Get(ctx, types.NamespacedName{Namespace: lease.Namespace, Name: name}, &job)
	switch {
	case err == nil:
		// 上次删除后状态写回可能失败。重试只能清理旧 UID 对应的 Workload。
		if jobUID != "" && jobUID != string(job.UID) {
			break
		}
		if !metav1.IsControlledBy(&job, lease) {
			return fmt.Errorf("refusing to delete Job %s owned by another controller", job.Name)
		}
		jobUID = string(job.UID)
		if err := r.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground), client.Preconditions{UID: &job.UID}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete surge job: %w", err)
		}
	case apierrors.IsNotFound(err):
		// 旧版状态没有 Job UID，只有在同名 Job 不存在时才按名称清理。
	default:
		return fmt.Errorf("get surge job: %w", err)
	}
	return r.deleteSurgeWorkloads(ctx, lease, jobUID)
}

// deleteSurgeWorkloads deletes the Workload(s) belonging to the surge Job, by job-uid label when
// the UID is known, otherwise by Kueue's "job-<jobname>-<hash>" naming scheme.
//
// Ownership is re-checked on every item before deletion (defence in depth): the label selector only
// narrows the list, and deletion must never depend on it alone, because the offline Workload that
// shares the namespace is the one object here that has to survive.
func (r *GPUAllocationReconciler) deleteSurgeWorkloads(ctx context.Context, lease *heterov1.GPUAllocation, jobUID string) error {
	_, err := r.listAndDeleteSurgeWorkloads(ctx, lease, jobUID)
	return err
}

// listAndDeleteSurgeWorkloads does the work of deleteSurgeWorkloads and returns how many it removed.
func (r *GPUAllocationReconciler) listAndDeleteSurgeWorkloads(ctx context.Context, lease *heterov1.GPUAllocation, jobUID string) (int, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kueueWorkloadListGVK)
	opts := []client.ListOption{client.InNamespace(lease.Namespace)}
	if jobUID != "" {
		opts = append(opts, client.MatchingLabels{kueueJobUIDLabel: jobUID})
	}
	if err := r.List(ctx, list, opts...); err != nil {
		return 0, fmt.Errorf("list surge workloads: %w", err)
	}
	if jobUID == "" && len(list.Items) > 0 {
		exists, err := r.surgeJobExists(ctx, lease)
		if err != nil || exists {
			return 0, err
		}
	}
	prefix := "job-" + surgeJobName(lease) + "-"
	removed := 0
	for i := range list.Items {
		wl := &list.Items[i]
		if jobUID != "" {
			if wl.GetLabels()[kueueJobUIDLabel] != jobUID {
				continue
			}
		} else if !strings.HasPrefix(wl.GetName(), prefix) {
			continue
		}
		wl.SetGroupVersionKind(kueueWorkloadGVK)
		uid := wl.GetUID()
		if err := r.Delete(ctx, wl, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return removed, fmt.Errorf("delete surge workload %s: %w", wl.GetName(), err)
		}
		removed++
	}
	return removed, nil
}

// ensureSurgeJob creates the surge Job if it does not exist yet.
func (r *GPUAllocationReconciler) ensureSurgeJob(ctx context.Context, lease *heterov1.GPUAllocation) error {
	defer measureStage("ensure_job")()
	var existing batchv1.Job
	err := r.Get(ctx, types.NamespacedName{Namespace: lease.Namespace, Name: surgeJobName(lease)}, &existing)
	if err == nil {
		if !metav1.IsControlledBy(&existing, lease) {
			return fmt.Errorf("Job %s is not owned by GPUAllocation %s", existing.Name, lease.Name)
		}
		lease.Status.SurgeJobName = existing.Name
		lease.Status.SurgeJobUID = string(existing.UID)
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get surge job: %w", err)
	}
	job := r.surgeJob(lease)
	if err := controllerutil.SetControllerReference(lease, job, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, job); err != nil {
		return fmt.Errorf("create surge job: %w", err)
	}
	lease.Status.SurgeJobName = job.Name
	lease.Status.SurgeJobUID = string(job.UID)
	return nil
}

// Pod counters can be nonzero between retries or while a parallel Job is unfinished.
func jobFinished(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
			return true
		}
	}
	return false
}

func (r *GPUAllocationReconciler) offlineJobStates(ctx context.Context, lease *heterov1.GPUAllocation) (pending, suspended []string, err error) {
	defer measureStage("offline_jobs")()
	key, value, _ := strings.Cut(lease.Spec.OfflineJobLabel, "=")
	var jobs batchv1.JobList
	if err := r.live().List(ctx, &jobs, client.InNamespace(lease.Namespace), client.MatchingLabels{key: value}); err != nil {
		return nil, nil, fmt.Errorf("list offline jobs: %w", err)
	}
	for _, j := range jobs.Items {
		if jobFinished(&j) {
			continue
		}
		if j.Spec.Suspend != nil && *j.Spec.Suspend {
			suspended = append(suspended, j.Name)
			continue
		}
		pending = append(pending, j.Name)
	}
	return pending, suspended, nil
}

// offlinePodsActive counts offline pods that have not terminated yet. A pod counts from Pending
// through terminated: one with a deletionTimestamp is still on the node, still using the elastic resource,
// until the kubelet confirms it is gone.
func (r *GPUAllocationReconciler) offlinePodsActive(ctx context.Context, lease *heterov1.GPUAllocation) (int, error) {
	defer measureStage("offline_pods")()
	key, value, _ := strings.Cut(lease.Spec.OfflineJobLabel, "=")
	var pods corev1.PodList
	if err := r.live().List(ctx, &pods, client.InNamespace(lease.Namespace), client.MatchingLabels{key: value}); err != nil {
		return 0, fmt.Errorf("list offline pods: %w", err)
	}
	active := 0
	for i := range pods.Items {
		switch pods.Items[i].Status.Phase {
		case corev1.PodSucceeded, corev1.PodFailed:
		default:
			active++
		}
	}
	return active, nil
}

// surgeJob builds the high-priority, Kueue-managed placeholder Job that contends for the elastic GPU quota.
func (r *GPUAllocationReconciler) surgeJob(lease *heterov1.GPUAllocation) *batchv1.Job {
	image := lease.Spec.SurgeJob.Image
	if image == "" {
		image = defaultSurgeImage
	}
	suspend := true // Kueue flips suspend=false once it admits the workload (after preempting offline).
	backoff := int32(0)
	labels := map[string]string{
		surgeJobLabel:                  surgeJobValue,
		"app.kubernetes.io/part-of":    "kube-hetero-ai",
		"app.kubernetes.io/component":  "gpu-surge-placeholder",
		"app.kubernetes.io/managed-by": "gpu-allocation-controller",
		kueueQueueLabel:                lease.Spec.QueueName,
		kueuePriorityClassLabel:        surgePriorityClass,
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      surgeJobName(lease),
			Namespace: lease.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			Suspend:      &suspend,
			BackoffLimit: &backoff,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:            "lease-holder",
						Image:           image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"python", "-c", "import time; time.sleep(3600000)"},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:                          resource.MustParse("10m"),
								corev1.ResourceMemory:                       resource.MustParse("16Mi"),
								corev1.ResourceName(lease.Spec.GPUResource): resource.MustParse("1"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:                          resource.MustParse("50m"),
								corev1.ResourceMemory:                       resource.MustParse("32Mi"),
								corev1.ResourceName(lease.Spec.GPUResource): resource.MustParse("1"),
							},
						},
					}},
				},
			},
		},
	}
}

func surgeJobName(lease *heterov1.GPUAllocation) string { return lease.Name + surgeJobSuffix }
