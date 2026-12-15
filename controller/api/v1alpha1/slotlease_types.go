// Package v1alpha1 contains the SlotLease API used by the Slot-Bridge controller.
// +kubebuilder:object:generate=true
// +groupName=hetero.ai
// +versionName=v1alpha1
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SlotLeaseSpec defines the desired state of SlotLease.
type SlotLeaseSpec struct {
	// leaseDeployment is the KEDA-scaled Deployment whose replica count signals online surge:
	// replicas >= surgeReplicas means slot-1 must serve online traffic.
	LeaseDeployment string `json:"leaseDeployment"`

	// surgeReplicas is the replica threshold on leaseDeployment that triggers preemption. Defaults to 2.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	SurgeReplicas int32 `json:"surgeReplicas,omitempty"`

	// offlineJobLabel selects the Kueue-managed offline Jobs that occupy the slot when not surging
	// (e.g. "hetero.ai/workload=offline-batch").
	OfflineJobLabel string `json:"offlineJobLabel"`

	// queueName is the Kueue LocalQueue both the offline Jobs and the surge Job are submitted to.
	QueueName string `json:"queueName"`

	// slotResource is the extended resource that represents the single elastic slot (e.g.
	// "hetero.ai/gpu-slot"). Its ClusterQueue nominal quota must be 1 so that online and
	// offline workloads actually contend for it.
	SlotResource string `json:"slotResource"`

	// node describes the remote agent that owns the slot.
	Node SlotNode `json:"node"`

	// surgeJob is the template for the high-priority Job the controller creates to make Kueue
	// preempt offline workloads. Only the container spec is configurable; the controller sets
	// resources, labels, priority and queue annotations.
	// +optional
	SurgeJob SurgeJobSpec `json:"surgeJob,omitempty"`
}

// SlotNode identifies the remote hetero-node-agent endpoint and how the gateway should route to it.
type SlotNode struct {
	// agentURL is the base URL of the remote agent (e.g. "http://c500-slot1:8000").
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

// SurgeJobSpec configures the placeholder Job created during online surge.
type SurgeJobSpec struct {
	// image is the container image for the lease-holder pod. Defaults to "python:3.10-slim".
	// +optional
	Image string `json:"image,omitempty"`

	// gatewayURL is the gateway base URL used to register the slot when it comes online.
	GatewayURL string `json:"gatewayURL"`
}

// SlotPhase is the coarse lifecycle state of the slot.
// +kubebuilder:validation:Enum=Offline;Surging;Online;Draining
type SlotPhase string

const (
	// SlotPhaseOffline means the offline batch workload owns the slot.
	SlotPhaseOffline SlotPhase = "Offline"
	// SlotPhaseSurging means online surge was requested and Kueue preemption is in flight.
	SlotPhaseSurging SlotPhase = "Surging"
	// SlotPhaseOnline means the slot is registered in the gateway and serving online traffic.
	SlotPhaseOnline SlotPhase = "Online"
	// SlotPhaseDraining retains the reservation until the offline agent reports zero requests.
	SlotPhaseDraining SlotPhase = "Draining"
)

// SlotLeaseStatus defines the observed state of SlotLease.
// SlotLeaseStatus is written with a JSON merge patch, which leaves out every field at its zero
// value. A status field that is "required" in the CRD therefore rejects the patch whenever it is
// zero (observed on the cluster: `driftCorrections: Required value` on a lease that had never
// drifted). Keep status fields optional.
type SlotLeaseStatus struct {
	// phase is the current slot lifecycle state.
	Phase SlotPhase `json:"phase"`

	// surgeJobName is the name of the surge Job when one exists.
	// +optional
	SurgeJobName string `json:"surgeJobName,omitempty"`

	// surgeJobUID distinguishes the recorded Job from a later Job with the same name.
	// +optional
	SurgeJobUID string `json:"surgeJobUID,omitempty"`

	// offlineJobsSuspended lists the offline Jobs Kueue has currently suspended.
	// +optional
	OfflineJobsSuspended []string `json:"offlineJobsSuspended,omitempty"`

	// offlinePodsActive is the number of offline pods that still held the slot at the last
	// reconcile while the surge was waiting for them to exit. A suspended Job can leave its pod
	// terminating for seconds, and until it is gone the slot is not free.
	// No omitempty: status is written with a JSON merge patch, so omitting the zero value made
	// this field permanently unobservable on the CR (it must be readable as 0 when the slot is free).
	// The CRD default keeps it observable even before the first surge: in steady state orig and
	// new both serialize as 0, so the merge patch carries no diff and the API server's defaulting
	// is what makes GET return 0. Keep the field optional - a required status field breaks the
	// merge patch with `Required value` whenever it is zero.
	// +kubebuilder:default:=0
	// +optional
	OfflinePodsActive int `json:"offlinePodsActive"`

	// preemptions counts completed offline-to-online switches.
	// +optional
	Preemptions int64 `json:"preemptions,omitempty"`

	// lastSwitchoverMs is the duration of the most recent surge-request-to-online transition.
	// +optional
	LastSwitchoverMs int64 `json:"lastSwitchoverMs,omitempty"`

	// readyObservedAt is when the agent was first seen ready (slot online and the upstream engine
	// loaded) for the latest surge; unset until then.
	// +optional
	ReadyObservedAt *metav1.Time `json:"readyObservedAt,omitempty"`

	// lastReadyMs is how long after the surge request the agent first reported that it can serve.
	// Unlike lastSwitchoverMs this includes engine load time. 0 means "not seen ready yet";
	// readyObservedAt is the authoritative marker.
	// +optional
	LastReadyMs int64 `json:"lastReadyMs,omitempty"`

	// driftCorrections counts times the controller read the agent or gateway back in a steady
	// phase, found them out of step with the lease, and re-applied the desired state.
	// +optional
	DriftCorrections int64 `json:"driftCorrections,omitempty"`

	// observedSlotMode and agentReady are the last state read back from the agent.
	// +optional
	ObservedSlotMode string `json:"observedSlotMode,omitempty"`
	// +optional
	AgentReady *bool `json:"agentReady,omitempty"`

	// surgeRequestedAt records when the current (or last) surge was first observed.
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
// +kubebuilder:resource:scope=Namespaced,shortName=slot
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Preemptions",type=integer,JSONPath=`.status.preemptions`
// +kubebuilder:printcolumn:name="Switchover(ms)",type=integer,JSONPath=`.status.lastSwitchoverMs`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SlotLease binds one remote GPU slot to Kueue-managed online/offline contention.
type SlotLease struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SlotLeaseSpec   `json:"spec"`
	Status SlotLeaseStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SlotLeaseList contains a list of SlotLease.
type SlotLeaseList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SlotLease `json:"items"`
}
