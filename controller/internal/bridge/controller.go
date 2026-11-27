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

// KubeAPI abstracts Kubernetes Deployment and Batch Job operations for reconciliation.
type KubeAPI interface {
	GetDeploymentReplicas(ctx context.Context, namespace, name string) (int32, error)
	ListBatchJobs(ctx context.Context, namespace, labelSelector string) ([]BatchJob, error)
	SetJobSuspended(ctx context.Context, namespace, name string, suspend bool) error
}

// AgentAPI abstracts remote hetero-node-agent slot mode transitions.
type AgentAPI interface {
	SetSlotMode(ctx context.Context, agentURL, mode string) error
}

// GatewayAPI abstracts dynamic slot registration on the Go AI Gateway.
type GatewayAPI interface {
	RegisterNode(ctx context.Context, gatewayURL string, node NodeRegistration) error
}

// BatchJob represents the minimal fields of a Kueue-managed K8s batch Job.
type BatchJob struct {
	Name      string
	Suspended bool
	Active    int32
	Succeeded int32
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

// Config configures the Slot-Bridge Controller reconciliation loop.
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

// Controller reconciles KEDA online-slot-lease replicas with Kueue Job suspension and Slot-1 routing.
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

// NewController constructs a Slot-Bridge Controller.
func NewController(cfg Config, kube KubeAPI, ag AgentAPI, gw GatewayAPI) *Controller {
	return &Controller{
		cfg:  cfg,
		kube: kube,
		ag:   ag,
		gw:   gw,
	}
}

// ReconcileOnce evaluates desired online slot replicas and drives SurgeOnline or Colocated state.
func (c *Controller) ReconcileOnce(ctx context.Context) error {
	replicas, err := c.kube.GetDeploymentReplicas(ctx, c.cfg.Namespace, c.cfg.LeaseDeployment)
	if err != nil {
		return fmt.Errorf("get deployment replicas: %w", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if replicas >= 2 && !c.surgeOnline {
		t0 := time.Now()
		jobs, err := c.kube.ListBatchJobs(ctx, c.cfg.Namespace, c.cfg.JobLabel)
		if err != nil {
			return fmt.Errorf("list offline jobs: %w", err)
		}
		for _, j := range jobs {
			if j.Succeeded > 0 || j.Suspended {
				continue
			}
			if err := c.kube.SetJobSuspended(ctx, c.cfg.Namespace, j.Name, true); err != nil {
				return fmt.Errorf("suspend job %s: %w", j.Name, err)
			}
		}
		if err := c.ag.SetSlotMode(ctx, c.cfg.Slot1AgentURL, "online"); err != nil {
			return fmt.Errorf("enable slot-1 online: %w", err)
		}
		if err := c.gw.RegisterNode(ctx, c.cfg.GatewayURL, c.cfg.Slot1Node); err != nil {
			return fmt.Errorf("register slot-1 in gateway: %w", err)
		}
		elapsedMs := uint64(time.Since(t0).Milliseconds())
		if elapsedMs == 0 {
			elapsedMs = 1
		}
		c.lastSwitchMs.Store(elapsedMs)
		c.preemptions.Add(1)
		c.surgeOnline = true
		log.Printf("[SurgeOnline] replicas=%d preempted_jobs=%d switchover_ms=%d", replicas, len(jobs), elapsedMs)
		return nil
	}

	if replicas <= 1 && c.surgeOnline {
		t0 := time.Now()
		if err := c.ag.SetSlotMode(ctx, c.cfg.Slot1AgentURL, "offline"); err != nil {
			return fmt.Errorf("drain slot-1 offline: %w", err)
		}
		jobs, err := c.kube.ListBatchJobs(ctx, c.cfg.Namespace, c.cfg.JobLabel)
		if err != nil {
			return fmt.Errorf("list offline jobs: %w", err)
		}
		for _, j := range jobs {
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

// IsSurgeOnline reports whether Slot-1 is currently serving online surge traffic.
func (c *Controller) IsSurgeOnline() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.surgeOnline
}

// MetricsHandler serves Prometheus exposition format metrics for the controller.
func (c *Controller) MetricsHandler(w http.ResponseWriter, _ *http.Request) {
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

// InClusterKubeClient uses the Pod's ServiceAccount token and CA to talk to the Kubernetes API.
type InClusterKubeClient struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewInClusterKubeClient creates a lightweight stdlib Kubernetes REST client.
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
		TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
	}
	return &InClusterKubeClient{
		baseURL: fmt.Sprintf("https://%s:%s", host, port),
		token:   string(bytes.TrimSpace(tokenBytes)),
		client:  &http.Client{Transport: tr, Timeout: 5 * time.Second},
	}, nil
}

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
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("k8s %s %s status=%d body=%s", method, path, resp.StatusCode, string(data))
	}
	return data, nil
}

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
	if dep.Spec.Replicas == nil {
		return 1, nil
	}
	return *dep.Spec.Replicas, nil
}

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

// HTTPClient implements AgentAPI and GatewayAPI over HTTP.
type HTTPClient struct {
	client *http.Client
}

// NewHTTPClient creates an HTTP client for agent and gateway control calls.
func NewHTTPClient() *HTTPClient {
	return &HTTPClient{client: &http.Client{Timeout: 4 * time.Second}}
}

func (h *HTTPClient) SetSlotMode(ctx context.Context, agentURL, mode string) error {
	return h.postJSON(ctx, agentURL+"/admin/slot_state", map[string]string{"slot_mode": mode})
}

func (h *HTTPClient) RegisterNode(ctx context.Context, gatewayURL string, node NodeRegistration) error {
	return h.postJSON(ctx, gatewayURL+"/admin/nodes/register", node)
}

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
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("POST %s status=%d body=%s", target, resp.StatusCode, string(body))
	}
	return nil
}
