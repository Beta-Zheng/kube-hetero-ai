// Package bridge 实现 Slot-Bridge Controller 的核心调谐逻辑与外部依赖抽象。
//
// 控制器以「在线租约 Deployment 的副本数」为触发信号，在两种状态间切换：副本数达到 2 时
// 挂起 Kueue 离线 Job、将 Slot-1 Agent 切为 online 并向网关注册节点；副本数回落到 1 时
// 先把 Slot-1 切为 offline 摘流，再恢复被挂起的离线 Job。
// KubeAPI、AgentAPI、GatewayAPI 三个接口抽象外部依赖，便于测试时替换为 fake 实现。
package bridge

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// KubeAPI 抽象调谐所需的 Kubernetes Deployment 与 Batch Job 操作。
// 引入接口是为了在单元测试中注入 fake 实现，避免依赖真实集群。
type KubeAPI interface {
	GetDeploymentReplicas(ctx context.Context, namespace, name string) (int32, error)
	ListBatchJobs(ctx context.Context, namespace, labelSelector string) ([]BatchJob, error)
	SetJobSuspended(ctx context.Context, namespace, name string, suspend bool) error
}

// AgentAPI 抽象远端异构节点 Agent 的槽位模式切换（online/offline）。
type AgentAPI interface {
	SetSlotMode(ctx context.Context, agentURL, mode string) error
}

// GatewayAPI 抽象 Go AI 网关上的动态节点注册，用于将 Slot-1 纳入在线流量池。
type GatewayAPI interface {
	RegisterNode(ctx context.Context, gatewayURL string, node NodeRegistration) error
}

// BatchJob 只保留调谐所需的最小字段，对应 Kueue 管理的 Kubernetes batch Job。
// Suspended 为 true 表示 Job 被挂起；Succeeded > 0 表示已完成，不应被再次挂起或恢复。
type BatchJob struct {
	Name      string
	Suspended bool
	Active    int32
	Succeeded int32
}

// NodeRegistration 对应网关 /admin/nodes/register 接口的 JSON 请求体。
// Preemptible 标记该节点为可抢占资源（即来自离线资源池的槽位）。
type NodeRegistration struct {
	NodeID      string `json:"node_id"`
	URL         string `json:"url"`
	Vendor      string `json:"vendor"`
	GPUModel    string `json:"gpu_model"`
	Region      string `json:"region"`
	Preemptible bool   `json:"preemptible"`
}

// Config 是 Slot-Bridge Controller 调谐循环的配置，通常由 main 从环境变量装载。
type Config struct {
	Namespace       string
	LeaseDeployment string
	JobLabel        string
	GatewayURL      string
	Slot1AgentURL   string
	Slot1Node       NodeRegistration
	PollInterval    time.Duration
	ListenAddr      string
}

// Controller 负责把 KEDA 在线租约的副本数变化，转换为 Kueue Job 挂起/恢复与 Slot-1 路由切换。
//
// mu 串行化调谐并保护 surgeOnline；preemptions 与 lastSwitchMs 由调谐 goroutine 写入、
// 由 /metrics HTTP goroutine 读取，因此使用原子类型避免数据竞争。
type Controller struct {
	cfg  Config
	kube KubeAPI
	ag   AgentAPI
	gw   GatewayAPI

	mu           sync.Mutex
	surgeOnline  bool
	preemptions  atomic.Uint64
	lastSwitchMs atomic.Uint64
}

// NewController 构造 Controller，注入调谐所需的配置与外部依赖实现。
func NewController(cfg Config, kube KubeAPI, ag AgentAPI, gw GatewayAPI) *Controller {
	return &Controller{
		cfg:  cfg,
		kube: kube,
		ag:   ag,
		gw:   gw,
	}
}

// ReconcileOnce 执行一次调谐：读取在线租约副本数，并据此驱动状态切换。
//
// 副本数 >= 2 且当前非 SurgeOnline 时进入扩容：挂起所有未完成且未挂起的离线 Job，
// 将 Slot-1 切为 online 并注册到网关；副本数 <= 1 且当前为 SurgeOnline 时进入恢复：
// 先把 Slot-1 切为 offline 摘流，再恢复被挂起的离线 Job。其余情况为空操作，保证幂等。
//
// 每一步失败都会包装错误返回，由调用方记录日志并在下一轮重试；已执行的步骤因状态判断
// 而具备幂等性，可安全重入。
func (c *Controller) ReconcileOnce(ctx context.Context) error {
	replicas, err := c.kube.GetDeploymentReplicas(ctx, c.cfg.Namespace, c.cfg.LeaseDeployment)
	if err != nil {
		return fmt.Errorf("get deployment replicas: %w", err)
	}

	// 在锁内完成状态判断与整个切换流程，避免指标读取方并发访问 surgeOnline，
	// 也防止同一状态的重复切换。
	c.mu.Lock()
	defer c.mu.Unlock()

	if replicas >= 2 && !c.surgeOnline {
		t0 := time.Now()
		jobs, err := c.kube.ListBatchJobs(ctx, c.cfg.Namespace, c.cfg.JobLabel)
		if err != nil {
			return fmt.Errorf("list offline jobs: %w", err)
		}
		for _, j := range jobs {
			// 已完成或已挂起的 Job 不重复处理，这是重入时的幂等保护。
			if j.Succeeded > 0 || j.Suspended {
				continue
			}
			if err := c.kube.SetJobSuspended(ctx, c.cfg.Namespace, j.Name, true); err != nil {
				return fmt.Errorf("suspend job %s: %w", j.Name, err)
			}
		}
		// 先让离线 Job 让出资源，再把 Slot-1 投入在线并注册到网关。
		if err := c.ag.SetSlotMode(ctx, c.cfg.Slot1AgentURL, "online"); err != nil {
			return fmt.Errorf("enable slot-1 online: %w", err)
		}
		if err := c.gw.RegisterNode(ctx, c.cfg.GatewayURL, c.cfg.Slot1Node); err != nil {
			return fmt.Errorf("register slot-1 in gateway: %w", err)
		}
		elapsedMs := uint64(time.Since(t0).Milliseconds())
		// 亚毫秒级切换记为 1ms，避免指标出现 0 造成误读。
		if elapsedMs == 0 {
			elapsedMs = 1
		}
		c.lastSwitchMs.Store(elapsedMs)
		c.preemptions.Add(1)
		c.surgeOnline = true
		// 日志中的 preempted_jobs 为本次列出的离线 Job 总数（含已跳过者）。
		log.Printf("[SurgeOnline] replicas=%d preempted_jobs=%d switchover_ms=%d", replicas, len(jobs), elapsedMs)
		return nil
	}

	if replicas <= 1 && c.surgeOnline {
		t0 := time.Now()
		// 先把 Slot-1 切为 offline 摘流，再恢复离线 Job，避免在线流量与离线任务争用同一槽位。
		if err := c.ag.SetSlotMode(ctx, c.cfg.Slot1AgentURL, "offline"); err != nil {
			return fmt.Errorf("drain slot-1 offline: %w", err)
		}
		jobs, err := c.kube.ListBatchJobs(ctx, c.cfg.Namespace, c.cfg.JobLabel)
		if err != nil {
			return fmt.Errorf("list offline jobs: %w", err)
		}
		for _, j := range jobs {
			// 仅恢复被挂起、且尚未完成的 Job。
			if j.Succeeded > 0 || !j.Suspended {
				continue
			}
			if err := c.kube.SetJobSuspended(ctx, c.cfg.Namespace, j.Name, false); err != nil {
				return fmt.Errorf("resume job %s: %w", j.Name, err)
			}
		}
		c.lastSwitchMs.Store(uint64(time.Since(t0).Milliseconds()))
		c.surgeOnline = false
		log.Printf("[Colocated] replicas=%d resumed_jobs=%d", replicas, len(jobs))
	}
	return nil
}

// IsSurgeOnline 报告 Slot-1 当前是否正承接在线扩容流量。
// 通过互斥锁读取，保证与调谐 goroutine 之间无数据竞争。
func (c *Controller) IsSurgeOnline() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.surgeOnline
}

// MetricsHandler 以 Prometheus 文本格式输出三个指标：当前在线槽位数（1 或 2）、
// 累计抢占次数与最近一次切换耗时（毫秒）。计数器/仪表值用原子类型读取，
// 可与调谐循环并发访问而无需加锁。
func (c *Controller) MetricsHandler(w http.ResponseWriter, _ *http.Request) {
	// Colocated 状态下仅 1 个在线槽位，SurgeOnline 时 Slot-1 加入，共 2 个。
	onlineSlots := 1
	if c.IsSurgeOnline() {
		onlineSlots = 2
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP hetero_slot_bridge_online_slots Active online slots managed by Slot-Bridge (1 or 2).\n")
	fmt.Fprintf(w, "# TYPE hetero_slot_bridge_online_slots gauge\n")
	fmt.Fprintf(w, "hetero_slot_bridge_online_slots %d\n", onlineSlots)
	fmt.Fprintf(w, "# HELP hetero_slot_bridge_preemptions_total Total offline-to-online slot preemption events.\n")
	fmt.Fprintf(w, "# TYPE hetero_slot_bridge_preemptions_total counter\n")
	fmt.Fprintf(w, "hetero_slot_bridge_preemptions_total %d\n", c.preemptions.Load())
	fmt.Fprintf(w, "# HELP hetero_slot_bridge_switchover_ms Latest slot switchover duration in milliseconds.\n")
	fmt.Fprintf(w, "# TYPE hetero_slot_bridge_switchover_ms gauge\n")
	fmt.Fprintf(w, "hetero_slot_bridge_switchover_ms %d\n", c.lastSwitchMs.Load())
}

// InClusterKubeClient 是极简的集群内 Kubernetes REST 客户端，
// 使用 Pod 挂载的 ServiceAccount token 与 CA 证书访问 API Server。
// 相比引入 client-go，这里只实现控制器需要的少数调用，依赖更少。
type InClusterKubeClient struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewInClusterKubeClient 从环境变量和 ServiceAccount 挂载目录构造客户端。
// 仅能在 Kubernetes Pod 内运行；缺少服务地址或凭证时返回错误。
func NewInClusterKubeClient() (*InClusterKubeClient, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, fmt.Errorf("missing KUBERNETES_SERVICE_HOST/PORT")
	}
	tokenBytes, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	if err != nil {
		return nil, err
	}
	caBytes, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caBytes)
	tr := &http.Transport{
		// 用集群 CA 校验 API Server 证书，并限定最低 TLS 1.2。
		TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
	}
	// token 文件末尾带换行，需去除空白后再作为 Bearer 凭证；客户端设置 5 秒超时防止请求悬挂。
	return &InClusterKubeClient{
		baseURL: fmt.Sprintf("https://%s:%s", host, port),
		token:   string(bytes.TrimSpace(tokenBytes)),
		client:  &http.Client{Transport: tr, Timeout: 5 * time.Second},
	}, nil
}

// do 是集群内 API 请求的公共封装：序列化请求体、附带 Bearer 凭证、限制响应体大小，
// 并把非 2xx 状态码连同响应体内容返回，便于定位 RBAC 或资源不存在等问题。
func (k *InClusterKubeClient) do(ctx context.Context, method, path, contentType string, body any) ([]byte, error) {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, k.baseURL+path, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+k.token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := k.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	// 读取上限为 2MiB，避免异常大响应耗尽内存；读取失败时仍按空响应体处理。
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("k8s %s %s status=%d body=%s", method, path, resp.StatusCode, string(data))
	}
	return data, nil
}

// GetDeploymentReplicas 读取指定 Deployment 的期望副本数，作为调谐的触发信号。
// spec.replicas 缺省时按 Kubernetes 默认值 1 处理。
func (k *InClusterKubeClient) GetDeploymentReplicas(ctx context.Context, namespace, name string) (int32, error) {
	raw, err := k.do(ctx, http.MethodGet, fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s", namespace, name), "", nil)
	if err != nil {
		return 0, err
	}
	var dep struct {
		Spec struct {
			Replicas *int32 `json:"replicas"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(raw, &dep); err != nil {
		return 0, err
	}
	// Kubernetes 中省略 spec.replicas 等价于 1。
	if dep.Spec.Replicas == nil {
		return 1, nil
	}
	return *dep.Spec.Replicas, nil
}

// ListBatchJobs 按 labelSelector 列出命名空间下的 batch Job，并转换为调谐所需的 BatchJob。
// spec.suspend 缺省视为 false（未挂起）。
func (k *InClusterKubeClient) ListBatchJobs(ctx context.Context, namespace, labelSelector string) ([]BatchJob, error) {
	q := url.Values{}
	if labelSelector != "" {
		q.Set("labelSelector", labelSelector)
	}
	raw, err := k.do(ctx, http.MethodGet, fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs?%s", namespace, q.Encode()), "", nil)
	if err != nil {
		return nil, err
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Suspend *bool `json:"suspend"`
			} `json:"spec"`
			Status struct {
				Active    int32 `json:"active"`
				Succeeded int32 `json:"succeeded"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, err
	}
	// 只映射调谐需要的字段；suspend 缺省为 false。
	out := make([]BatchJob, 0, len(list.Items))
	for _, item := range list.Items {
		out = append(out, BatchJob{
			Name:      item.Metadata.Name,
			Suspended: item.Spec.Suspend != nil && *item.Spec.Suspend,
			Active:    item.Status.Active,
			Succeeded: item.Status.Succeeded,
		})
	}
	return out, nil
}

// SetJobSuspended 通过 JSON merge patch 修改 Job 的 spec.suspend 以挂起/恢复任务，
// Kueue 据此释放或重新准入离线资源。
func (k *InClusterKubeClient) SetJobSuspended(ctx context.Context, namespace, name string, suspend bool) error {
	patch := map[string]any{"spec": map[string]any{"suspend": suspend}}
	_, err := k.do(
		ctx,
		http.MethodPatch,
		fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs/%s", namespace, name),
		"application/merge-patch+json",
		patch,
	)
	return err
}

// HTTPClient 同时实现 AgentAPI 与 GatewayAPI，通过 HTTP 调用远端控制端点。
type HTTPClient struct {
	client *http.Client
}

// NewHTTPClient 创建带 4 秒超时的 HTTP 客户端，避免下游无响应时阻塞调谐循环。
func NewHTTPClient() *HTTPClient {
	return &HTTPClient{client: &http.Client{Timeout: 4 * time.Second}}
}

// SetSlotMode 请求 Agent 的 /admin/slot_state，将槽位模式切换为 mode（online/offline）。
func (h *HTTPClient) SetSlotMode(ctx context.Context, agentURL, mode string) error {
	return h.postJSON(ctx, agentURL+"/admin/slot_state", map[string]string{"slot_mode": mode})
}

// RegisterNode 调用网关的 /admin/nodes/register，把 Slot-1 动态注册进在线流量池。
func (h *HTTPClient) RegisterNode(ctx context.Context, gatewayURL string, node NodeRegistration) error {
	return h.postJSON(ctx, gatewayURL+"/admin/nodes/register", node)
}

// postJSON 是 Agent/Gateway 控制请求的公共封装：序列化 JSON、设置 Content-Type，
// 并把非 2xx 的状态码与截断后的响应体一起返回。
func (h *HTTPClient) postJSON(ctx context.Context, target string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		// 只读取前 4096 字节用于错误诊断，避免大响应体占用内存。
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("POST %s status=%d body=%s", target, resp.StatusCode, string(body))
	}
	return nil
}
