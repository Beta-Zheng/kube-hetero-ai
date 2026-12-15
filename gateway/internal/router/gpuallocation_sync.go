package router

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
)

// GPUAllocationGVR 是 GPUAllocation CRD 的 GroupVersionResource。
var GPUAllocationGVR = schema.GroupVersionResource{
	Group:    "hetero.ai",
	Version:  "v1alpha1",
	Resource: "gpuallocations",
}

var (
	gpuAllocationSyncEvents = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hetero_gateway_gpuallocation_sync_events_total",
			Help: "Total GPUAllocation watch events processed by this gateway replica.",
		},
		[]string{"event"},
	)
	gpuAllocationSyncedGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "hetero_gateway_gpuallocation_synced",
			Help: "Whether the gateway GPUAllocation informer completed initial cache sync (1=synced, 0=not synced).",
		},
	)
)

func init() {
	prometheus.MustRegister(gpuAllocationSyncEvents, gpuAllocationSyncedGauge)
}

// GPUAllocationSyncer 通过 Kubernetes Dynamic Informer 监听 GPUAllocation，
// 将弹性 GPU 节点配置同步到本地 DiscoveryRegistry，并在网关重启时重建注册表。
type GPUAllocationSyncer struct {
	client     dynamic.Interface
	namespace  string
	resync     time.Duration
	registry   *DiscoveryRegistry
	onRegister func(config.BackendEndpoint)

	mu             sync.Mutex
	staticNodes    map[string]struct{}
	leaseNodes     map[string]string
	leaseEndpoints map[string]config.BackendEndpoint
	leasePhases    map[string]string
	synced         atomic.Bool
}

// NewGPUAllocationSyncer 创建 GPUAllocation 监听器。
// staticEndpoints 中的节点受保护：删除 GPUAllocation 不会移除静态配置的节点。
func NewGPUAllocationSyncer(
	client dynamic.Interface,
	namespace string,
	registry *DiscoveryRegistry,
	staticEndpoints []config.BackendEndpoint,
	onRegister func(config.BackendEndpoint),
) *GPUAllocationSyncer {
	staticSet := make(map[string]struct{}, len(staticEndpoints))
	for _, ep := range staticEndpoints {
		id := strings.TrimSpace(ep.NodeID)
		if id == "" {
			id = strings.TrimRight(strings.TrimSpace(ep.URL), "/")
		}
		if id != "" {
			staticSet[id] = struct{}{}
		}
	}
	return &GPUAllocationSyncer{
		client:         client,
		namespace:      namespace,
		resync:         30 * time.Second,
		registry:       registry,
		onRegister:     onRegister,
		staticNodes:    staticSet,
		leaseNodes:     make(map[string]string),
		leaseEndpoints: make(map[string]config.BackendEndpoint),
		leasePhases:    make(map[string]string),
	}
}

// Synced 返回初始 List/Watch 缓存是否已同步完成。
func (s *GPUAllocationSyncer) Synced() bool {
	return s.synced.Load()
}

// Start 启动 Dynamic Informer，并等待 syncTimeout 完成首次全量列表同步。
// Informer 在后台持续运行直至 ctx 取消。
func (s *GPUAllocationSyncer) Start(ctx context.Context, syncTimeout time.Duration) error {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(s.client, s.resync, s.namespace, nil)
	informer := factory.ForResource(GPUAllocationGVR).Informer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			s.handleUpsert(ctx, obj, "add")
		},
		UpdateFunc: func(_, newObj any) {
			s.handleUpsert(ctx, newObj, "update")
		},
		DeleteFunc: func(obj any) {
			s.handleDelete(obj)
		},
	}); err != nil {
		return fmt.Errorf("register gpuallocation event handler: %w", err)
	}

	factory.Start(ctx.Done())

	waitCtx := ctx
	var cancel context.CancelFunc
	if syncTimeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, syncTimeout)
		defer cancel()
	}
	if cache.WaitForCacheSync(waitCtx.Done(), informer.HasSynced) {
		s.synced.Store(true)
		gpuAllocationSyncedGauge.Set(1)
		return nil
	}

	// 首次同步超时不阻塞网关启动，后台继续等待缓存就绪后将同步指标置为 1。
	go func() {
		if cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
			s.synced.Store(true)
			gpuAllocationSyncedGauge.Set(1)
			log.Printf("gpuallocation informer cache synced (namespace=%s)", s.namespace)
		}
	}()
	return fmt.Errorf("gpuallocation informer initial sync did not complete within %s", syncTimeout)
}

// ParseGPUAllocationEndpoint 从 GPUAllocation 对象提取节点注册信息与当前阶段。
func ParseGPUAllocationEndpoint(obj *unstructured.Unstructured) (config.BackendEndpoint, string, bool) {
	if obj == nil {
		return config.BackendEndpoint{}, "", false
	}
	rawURL, _, _ := unstructured.NestedString(obj.Object, "spec", "node", "registration", "url")
	rawURL = strings.TrimRight(strings.TrimSpace(rawURL), "/")
	if rawURL == "" {
		return config.BackendEndpoint{}, "", false
	}
	nodeID, _, _ := unstructured.NestedString(obj.Object, "spec", "node", "registration", "node_id")
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		nodeID = rawURL
	}
	vendor, _, _ := unstructured.NestedString(obj.Object, "spec", "node", "registration", "vendor")
	gpuModel, _, _ := unstructured.NestedString(obj.Object, "spec", "node", "registration", "gpu_model")
	region, _, _ := unstructured.NestedString(obj.Object, "spec", "node", "registration", "region")
	preemptible, _, _ := unstructured.NestedBool(obj.Object, "spec", "node", "registration", "preemptible")
	phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")

	return config.BackendEndpoint{
		NodeID:      nodeID,
		URL:         rawURL,
		Vendor:      strings.TrimSpace(vendor),
		GPUModel:    strings.TrimSpace(gpuModel),
		Region:      strings.TrimSpace(region),
		Preemptible: preemptible,
	}, strings.TrimSpace(phase), true
}

func (s *GPUAllocationSyncer) handleUpsert(ctx context.Context, obj any, event string) {
	u, ok := toUnstructured(obj)
	if !ok {
		return
	}
	key := leaseKey(u)
	ep, phase, valid := ParseGPUAllocationEndpoint(u)

	var (
		unregisterID string
		registered   config.BackendEndpoint
		shouldPrime  bool
		shouldPoll   bool
	)

	s.mu.Lock()
	oldID := s.leaseNodes[key]
	oldEp := s.leaseEndpoints[key]
	oldPhase := s.leasePhases[key]

	if oldID != "" && (!valid || oldID != ep.NodeID) {
		delete(s.leaseNodes, key)
		delete(s.leaseEndpoints, key)
		delete(s.leasePhases, key)
		if !s.isNodeReferencedLocked(oldID) {
			unregisterID = oldID
		}
	}

	if valid {
		s.leaseNodes[key] = ep.NodeID
		s.leaseEndpoints[key] = ep
		s.leasePhases[key] = phase
		shouldPrime = oldID != ep.NodeID || oldEp != ep
		shouldPoll = event == "add" || oldID != ep.NodeID || oldEp != ep || oldPhase != phase
	}
	s.mu.Unlock()

	if unregisterID != "" {
		s.registry.Unregister(unregisterID)
	}
	if !valid {
		return
	}

	registered = s.registry.Register(ep)
	if shouldPrime && s.onRegister != nil {
		s.onRegister(registered)
	}
	gpuAllocationSyncEvents.WithLabelValues(event).Inc()
	if shouldPoll && ctx.Err() == nil {
		go s.registry.PollNode(ctx, registered.NodeID)
	}
}

func (s *GPUAllocationSyncer) handleDelete(obj any) {
	u, ok := toUnstructured(obj)
	if !ok {
		return
	}
	key := leaseKey(u)
	parsedEp, _, parsedOK := ParseGPUAllocationEndpoint(u)

	var unregisterID string
	s.mu.Lock()
	nodeID := s.leaseNodes[key]
	if nodeID == "" && parsedOK {
		nodeID = parsedEp.NodeID
	}
	delete(s.leaseNodes, key)
	delete(s.leaseEndpoints, key)
	delete(s.leasePhases, key)
	if nodeID != "" && !s.isNodeReferencedLocked(nodeID) {
		unregisterID = nodeID
	}
	s.mu.Unlock()

	if unregisterID != "" {
		s.registry.Unregister(unregisterID)
	}
	gpuAllocationSyncEvents.WithLabelValues("delete").Inc()
}

// 调用方须持有 s.mu。
func (s *GPUAllocationSyncer) isNodeReferencedLocked(nodeID string) bool {
	if _, isStatic := s.staticNodes[nodeID]; isStatic {
		return true
	}
	for _, id := range s.leaseNodes {
		if id == nodeID {
			return true
		}
	}
	return false
}

func leaseKey(u *unstructured.Unstructured) string {
	return u.GetNamespace() + "/" + u.GetName()
}

func toUnstructured(obj any) (*unstructured.Unstructured, bool) {
	if u, ok := obj.(*unstructured.Unstructured); ok {
		return u, true
	}
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		u, ok := tombstone.Obj.(*unstructured.Unstructured)
		return u, ok
	}
	return nil, false
}
