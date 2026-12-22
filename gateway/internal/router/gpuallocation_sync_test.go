package router

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func makeGPUAllocationObj(namespace, name, nodeID, url, phase string) *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "hetero.ai/v1alpha1",
			"kind":       "GPUAllocation",
			"metadata": map[string]any{
				"name":      name,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"node": map[string]any{
					"registration": map[string]any{
						"node_id":     nodeID,
						"url":         url,
						"vendor":      "metax",
						"gpu_model":   "MetaX-C500-64G",
						"region":      "cn-east",
						"preemptible": true,
					},
				},
			},
			"status": map[string]any{
				"phase": phase,
			},
		},
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func hasBackend(reg *DiscoveryRegistry, nodeID string) (BackendState, bool) {
	for _, b := range reg.Snapshot() {
		if b.Endpoint.NodeID == nodeID {
			return b, true
		}
	}
	return BackendState{}, false
}

func TestGPUAllocationSyncerRebuildsOnStartupAndWatchesLifecycle(t *testing.T) {
	const ns = "kube-hetero-ai"

	var firstOnline atomic.Bool
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			if firstOnline.Load() {
				fmt.Fprint(w, `{"status":"ok","node_id":"moark-c500-elastic-1","serving_mode":"online","ready":true}`)
			} else {
				fmt.Fprint(w, `{"status":"ok","node_id":"moark-c500-elastic-1","serving_mode":"offline","ready":false}`)
			}
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer firstServer.Close()

	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			fmt.Fprint(w, `{"status":"ok","node_id":"moark-c500-elastic-2","serving_mode":"online","ready":true}`)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer secondServer.Close()

	staticEp := config.BackendEndpoint{NodeID: "static-c500", URL: "http://static-c500:8000", Vendor: "metax"}
	reg := NewDiscoveryRegistry([]config.BackendEndpoint{staticEp}, time.Hour)
	reg.client = firstServer.Client()

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		GPUAllocationGVR: "GPUAllocationList",
	}
	existing := makeGPUAllocationObj(ns, "c500-elastic-1", "moark-c500-elastic-1", firstServer.URL, "Offline")
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, existing)

	var (
		primedMu sync.Mutex
		primed   []string
	)
	syncer := NewGPUAllocationSyncer(dynClient, ns, reg, []config.BackendEndpoint{staticEp}, func(ep config.BackendEndpoint) {
		primedMu.Lock()
		primed = append(primed, ep.NodeID)
		primedMu.Unlock()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Startup List rebuilds dynamic node registry before returning.
	if err := syncer.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !syncer.Synced() {
		t.Fatal("expected syncer.Synced() == true")
	}
	waitForCondition(t, 2*time.Second, func() bool {
		b, ok := hasBackend(reg, "moark-c500-elastic-1")
		return ok && b.ServingMode == "offline"
	}, "initial GPUAllocation registration and probe")

	// 2. Phase transition Online triggers immediate re-probe without waiting for poll tick.
	firstOnline.Store(true)
	updated := makeGPUAllocationObj(ns, "c500-elastic-1", "moark-c500-elastic-1", firstServer.URL, "Online")
	if _, err := dynClient.Resource(GPUAllocationGVR).Namespace(ns).Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update first allocation: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		b, ok := hasBackend(reg, "moark-c500-elastic-1")
		return ok && b.Healthy && b.ServingMode == "online"
	}, "immediate probe after Online phase update")

	// 3. Adding a second GPUAllocation dynamically registers it.
	secondBackend := makeGPUAllocationObj(ns, "c500-elastic-2", "moark-c500-elastic-2", secondServer.URL, "Online")
	if _, err := dynClient.Resource(GPUAllocationGVR).Namespace(ns).Create(ctx, secondBackend, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create second allocation: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		b, ok := hasBackend(reg, "moark-c500-elastic-2")
		return ok && b.Healthy
	}, "second GPUAllocation dynamic add")

	// 4. Deleting GPUAllocation unregisters its dynamic node, while keeping static backend intact.
	if err := dynClient.Resource(GPUAllocationGVR).Namespace(ns).Delete(ctx, "c500-elastic-2", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete second allocation: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		_, ok := hasBackend(reg, "moark-c500-elastic-2")
		return !ok
	}, "second backend unregister on GPUAllocation delete")

	if _, ok := hasBackend(reg, "static-c500"); !ok {
		t.Fatal("static backend must remain registered")
	}

	primedMu.Lock()
	defer primedMu.Unlock()
	if len(primed) < 2 {
		t.Fatalf("expected onRegister to be called for both backends, got %v", primed)
	}
}

func TestDiscoveryRegistryUnregister(t *testing.T) {
	reg := NewDiscoveryRegistry([]config.BackendEndpoint{
		{NodeID: "n1", URL: "http://n1:8000"},
		{NodeID: "n2", URL: "http://n2:8000"},
	}, time.Second)

	if !reg.Unregister("n2") {
		t.Fatal("expected Unregister(n2) to return true")
	}
	if reg.Unregister("n2") {
		t.Fatal("expected second Unregister(n2) to return false")
	}
	if _, ok := hasBackend(reg, "n2"); ok {
		t.Fatal("n2 should be removed from snapshot")
	}
	if _, ok := hasBackend(reg, "n1"); !ok {
		t.Fatal("n1 should remain in snapshot")
	}
}
