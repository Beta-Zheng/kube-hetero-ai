// Package remotenode wraps the control-plane side effects of a backend transition:
// flipping the remote hetero-node-agent backend mode and registering the node in the gateway.
package remotenode

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
)

// Serving modes understood by hetero-node-agent /admin/backend_state.
const (
	ModeOnline  = "online"
	ModeOffline = "offline"
	ModeSleep   = "sleep"
)

// Missing device evidence must remain distinct from an explicit zero reading.
type EngineState struct {
	BatchPod   string `json:"batch_pod"`
	UsedMiB    *int64 `json:"engine_used_mib"`
	IdleMaxMiB *int64 `json:"engine_idle_max_mib"`
	DeviceUUID string `json:"device_uuid"`
	Allocation string `json:"allocation"`
	Phase      string `json:"engine_phase"`
	Revision   string `json:"engine_revision"`
}
type BackendState struct {
	EngineState
	ReadyReported bool
	Inflight      *int
	ServingMode   string
	Ready         bool
}

// RemoteNode abstracts the agent and gateway control calls so the reconciler can be tested offline.
type RemoteNode interface {
	// SetServingMode switches the remote agent's backend between online and offline.
	SetServingMode(ctx context.Context, agentURL, mode string) error
	// RegisterNode registers (or refreshes) the backend endpoint in the AI gateway.
	RegisterNode(ctx context.Context, gatewayURL string, reg heterov1.NodeRegistration) error
	// GetBackendState reads the agent's current backend state from its /health body.
	GetBackendState(ctx context.Context, agentURL string) (BackendState, error)
	GatewayState(ctx context.Context, gatewayURL string, reg heterov1.NodeRegistration) (bool, bool, error)
}

// HTTPClient implements RemoteNode over plain HTTP.
type HTTPClient struct {
	client *http.Client
}

// NewHTTPClient creates an HTTP client for agent and gateway control calls.
func NewHTTPClient() *HTTPClient {
	return &HTTPClient{client: &http.Client{Timeout: 4 * time.Second}}
}

func (h *HTTPClient) SetServingMode(ctx context.Context, agentURL, mode string) error {
	return h.postJSON(ctx, agentURL+"/admin/backend_state", map[string]string{"serving_mode": mode})
}

func (h *HTTPClient) RegisterNode(ctx context.Context, gatewayURL string, reg heterov1.NodeRegistration) error {
	return h.postJSON(ctx, gatewayURL+"/admin/nodes/register", reg)
}

// healthBody is the part of the agent /health body the control plane decides on. /health is
// liveness and answers 200 for an offline backend, so the state has to come from the body.
type healthBody struct {
	EngineState
	Inflight    *int   `json:"inflight_requests"`
	ServingMode string `json:"serving_mode"`
	Ready       *bool  `json:"ready"`
}

func (h *HTTPClient) GetBackendState(ctx context.Context, agentURL string) (BackendState, error) {
	var body healthBody
	if err := h.getJSON(ctx, agentURL+"/health", &body); err != nil {
		return BackendState{}, fmt.Errorf("read agent serving state: %w", err)
	}
	// An agent that predates the ready field ties readiness to serving_mode.
	ready := body.Ready != nil && *body.Ready
	if body.Ready == nil {
		ready = body.ServingMode == ModeOnline
	}
	return BackendState{EngineState: body.EngineState, ReadyReported: body.Ready != nil, ServingMode: body.ServingMode, Ready: ready, Inflight: body.Inflight}, nil
}

func (h *HTTPClient) NodeRegistered(ctx context.Context, gatewayURL, nodeID string) (bool, error) {
	ok, _, err := h.GatewayState(ctx, gatewayURL, heterov1.NodeRegistration{NodeID: nodeID})
	return ok, err
}

func (h *HTTPClient) GatewayState(ctx context.Context, gatewayURL string, reg heterov1.NodeRegistration) (bool, bool, error) {
	var body struct {
		Backends []struct {
			Healthy     bool   `json:"healthy"`
			Ready       bool   `json:"ready"`
			ServingMode string `json:"serving_mode"`
			CircuitOpen bool   `json:"circuit_open"`
			Endpoint    struct {
				URL    string `json:"url"`
				NodeID string `json:"node_id"`
			} `json:"endpoint"`
		} `json:"backends"`
	}
	if err := h.getJSON(ctx, gatewayURL+"/admin/backends", &body); err != nil {
		return false, false, fmt.Errorf("read gateway routing table: %w", err)
	}
	for _, b := range body.Backends {
		if b.Endpoint.NodeID == reg.NodeID && (reg.URL == "" || strings.TrimRight(b.Endpoint.URL, "/") == strings.TrimRight(reg.URL, "/")) {
			return true, b.Healthy && b.Ready && b.ServingMode == ModeOnline && !b.CircuitOpen, nil
		}
	}
	return false, false, nil
}

func (h *HTTPClient) getJSON(ctx context.Context, target string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("GET %s status=%d body=%s", target, resp.StatusCode, string(body))
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

type EngineCommand struct {
	PodUID     string `json:"pod_uid,omitempty"`
	DeviceUUID string `json:"device_uuid"`
	Allocation string `json:"allocation"`
	Revision   string `json:"revision"`
	Mode       string `json:"mode"`
}

func (h *HTTPClient) SetEngine(ctx context.Context, url string, cmd EngineCommand) error {
	return h.postJSON(ctx, url+"/admin/engine", cmd)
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
	if _, ok := payload.(EngineCommand); ok {
		token := os.Getenv("ENGINE_CONTROL_TOKEN")
		if token == "" {
			return fmt.Errorf("missing ENGINE_CONTROL_TOKEN")
		}
		mac := hmac.New(sha256.New, []byte(token))
		mac.Write(raw)
		req.Header.Set("X-Engine-Signature", hex.EncodeToString(mac.Sum(nil)))
	}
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
