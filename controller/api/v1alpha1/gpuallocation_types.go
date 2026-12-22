// Package v1alpha1 contains the GPUAllocation API used by the external resource reconciler.
// +kubebuilder:object:generate=true
// +groupName=hetero.ai
// +versionName=v1alpha1
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// GPUAllocationSpec defines the desired state of GPUAllocation.
type GPUAllocationSpec struct {
	// CapacityUnits is measured sustainable throughput in units of one deployment replica.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000000
	CapacityUnits int32 `json:"capacityUnits,omitempty"`
	// BatchEngine enables Pod-bound offline inference on the same managed device.
	BatchEngine bool `json:"batchEngine,omitempty"`

	// SleepOnScaleDown requests verified level-1 sleep instead of process exit.
	SleepOnScaleDown bool `json:"sleepOnScaleDown,omitempty"`
	// MaxScaleDownDelaySeconds caps the hold based on the last observed time to readiness.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	MaxScaleDownDelaySeconds int32 `json:"maxScaleDownDelaySeconds,omitempty"`

	// leaseDeployment is the KEDA-scaled Deployment whose replica count signals online surge:
	// replicas >= surgeReplicas means the elastic GPU must serve online traffic.
	LeaseDeployment string `json:"leaseDeployment"`

	// surgeReplicas is the replica threshold on leaseDeployment that triggers preemption. Defaults to 2.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	SurgeReplicas int32 `json:"surgeReplicas,omitempty"`

	// offlineJobLabel selects the Kueue-managed offline Jobs that occupy the GPU when not serving online
	// (e.g. "hetero.ai/workload=offline-batch").
	OfflineJobLabel string `json:"offlineJobLabel"`

	// queueName is the Kueue LocalQueue both the offline Jobs and the preemption placeholder Job are submitted to.
	QueueName string `json:"queueName"`

	// gpuResource is the extended resource that represents one elastic GPU unit (e.g.
	// "hetero.ai/elastic-gpu"). Its ClusterQueue nominal quota governs online/offline contention.
	GPUResource string `json:"gpuResource"`

	// node describes the remote agent that owns the elastic GPU.
	Node AllocationNode `json:"node"`

	// surgeJob is the template for the high-priority Job the controller creates to make Kueue
	// preempt offline workloads. Only the container spec is configurable; the controller sets
	// resources, labels, priority and queue annotations.
	// +optional
	SurgeJob SurgeJobSpec `json:"surgeJob,omitempty"`
}

// AllocationNode identifies the remote hetero-node-agent endpoint and how the gateway should route to it.
// +kubebuilder:validation:XValidation:rule="has(self.deviceUUID) == has(oldSelf.deviceUUID) && (!has(self.deviceUUID) || (self.deviceUUID == oldSelf.deviceUUID && self.agentURL == oldSelf.agentURL && self.registration.url == self.agentURL))",message="device UUID and agent binding are immutable in agent-managed mode"
type AllocationNode struct {
	// DeviceUUID enables agent-managed inference engine lifecycle on an exclusive GPU.
	// +kubebuilder:validation:Pattern="^(GPU|MX)-[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$"
	DeviceUUID string `json:"deviceUUID,omitempty"`
	// agentURL is the base URL of the remote agent (e.g. "http://c500-elastic-1:8000").
	AgentURL string `json:"agentURL"`

	// registration is forwarded verbatim to the gateway /admin/nodes/register endpoint.
	Registration NodeRegistration `json:"registration"`
}

// NodeRegistration matches the gateway /admin/nodes/register JSON payload.
type NodeRegistration struct {
	NodeID      string `json:"node_id"`
	URL         string `json:"url"`
	Vendor      string `json:"vendor"`
	GPUModel    string `json:"gpu_model"`
	Region      string `json:"region"`
	Preemptible bool   `json:"preemptible"`
}

// SurgeJobSpec configures the preemption placeholder Job created during online scale-out.
type SurgeJobSpec struct {
	// image is the container image for the lease-holder pod. Defaults to "python:3.10-slim".
	// +optional
	Image string `json:"image,omitempty"`

	// gatewayURL is the gateway base URL used to register and verify the node when it comes online.
	GatewayURL string `json:"gatewayURL"`
}

// AllocationPhase is the coarse lifecycle state of the GPUAllocation.
// +kubebuilder:validation:Enum=Offline;Preempting;Online;Draining
type AllocationPhase string

const (
	// AllocationPhaseOffline means the offline batch workload owns the elastic GPU.
	AllocationPhaseOffline AllocationPhase = "Offline"
	// AllocationPhasePreempting means online scale-out was requested and Kueue preemption is in flight.
	AllocationPhasePreempting AllocationPhase = "Preempting"
	// AllocationPhaseOnline means the elastic GPU is registered in the gateway and serving online traffic.
	AllocationPhaseOnline AllocationPhase = "Online"
	// AllocationPhaseDraining retains the reservation until the remote agent reports zero in-flight requests.
	AllocationPhaseDraining AllocationPhase = "Draining"
)

// GPUAllocationStatus defines the observed state of GPUAllocation.
// GPUAllocationStatus is written with a JSON merge patch, which leaves out every field at its zero
// value. A status field that is "required" in the CRD therefore rejects the patch whenever it is
// zero (observed on the cluster: `driftCorrections: Required value` on an allocation that had never
// drifted). Keep status fields optional.
type GPUAllocationStatus struct {
	ScaleDownSinceMs   int64  `json:"scaleDownSinceMs,omitempty"`
	EnginePhase        string `json:"enginePhase,omitempty"`
	ObservedDeviceUUID string `json:"observedDeviceUUID,omitempty"`
	// phase is the current GPU allocation lifecycle state.
	Phase AllocationPhase `json:"phase"`

	// surgeJobName is the name of the preemption placeholder Job when one exists.
	// +optional
	SurgeJobName string `json:"surgeJobName,omitempty"`

	// surgeJobUID distinguishes the recorded Job from a later Job with the same name.
	// +optional
	SurgeJobUID string `json:"surgeJobUID,omitempty"`

	// offlineJobsSuspended lists the offline Jobs Kueue has currently suspended.
	// +optional
	OfflineJobsSuspended []string `json:"offlineJobsSuspended,omitempty"`

	// offlinePodsActive is the number of offline pods that still held the GPU at the last
	// reconcile while preemption was waiting for them to exit. A suspended Job can leave its pod
	// terminating for seconds, and until it is gone the GPU is not free.
	// No omitempty: status is written with a JSON merge patch, so omitting the zero value made
	// this field permanently unobservable on the CR (it must be readable as 0 when the GPU is free).
	// The CRD default keeps it observable even before the first preemption: in steady state orig and
	// new both serialize as 0, so the merge patch carries no diff and the API server's defaulting
	// is what makes GET return 0. Keep the field optional - a required status field breaks the
	// merge patch with `Required value` whenever it is zero.
	// +kubebuilder:default:=0
	// +optional
	OfflinePodsActive int `json:"offlinePodsActive"`

	// preemptions counts completed offline-to-online switches.
	// +optional
	Preemptions int64 `json:"preemptions,omitempty"`

	// lastSwitchoverMs is the duration of the most recent preemption-request-to-online transition.
	// +optional
	LastSwitchoverMs int64 `json:"lastSwitchoverMs,omitempty"`

	// readyObservedAt is when the agent and all ready gateway replicas were first seen ready
	// for the latest scale-out; unset until then.
	// +optional
	ReadyObservedAt *metav1.Time `json:"readyObservedAt,omitempty"`

	// lastReadyMs is how long after the scale-out request serving capacity first converged.
	// Unlike lastSwitchoverMs this includes engine load time. 0 means "not seen ready yet";
	// readyObservedAt is the authoritative marker.
	// +optional
	LastReadyMs int64 `json:"lastReadyMs,omitempty"`

	// driftCorrections counts times the controller read the agent or gateway back in a steady
	// phase, found them out of step with the allocation, and re-applied the desired state.
	// +optional
	DriftCorrections int64 `json:"driftCorrections,omitempty"`

	// observedServingMode and agentReady are the last state read back from the agent.
	// +optional
	ObservedServingMode string `json:"observedServingMode,omitempty"`
	// +optional
	AgentReady *bool `json:"agentReady,omitempty"`

	// surgeRequestedAt records when the current (or last) scale-out was first observed.
	// +optional
	SurgeRequestedAt *metav1.Time `json:"surgeRequestedAt,omitempty"`

	// conditions expose the latest reconcile outcome.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedGeneration is the most recent generation seen by the controller.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=gpualloc
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Preemptions",type=integer,JSONPath=`.status.preemptions`
// +kubebuilder:printcolumn:name="Switchover(ms)",type=integer,JSONPath=`.status.lastSwitchoverMs`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// GPUAllocation binds one remote elastic GPU to Kueue-managed online/offline contention.
type GPUAllocation struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   GPUAllocationSpec   `json:"spec"`
	Status GPUAllocationStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// GPUAllocationList contains a list of GPUAllocation.
type GPUAllocationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []GPUAllocation `json:"items"`
}
