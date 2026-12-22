package remotenode

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
)

func TestHTTPClientPostsServingModeAndRegistration(t *testing.T) {
	var gotPath, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("content-type = %q", ct)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c := NewHTTPClient()

	if err := c.SetServingMode(context.Background(), srv.URL, ModeOnline); err != nil {
		t.Fatalf("SetServingMode: %v", err)
	}
	if gotPath != "/admin/backend_state" || !strings.Contains(gotBody, `"serving_mode":"online"`) {
		t.Fatalf("SetServingMode hit %s with %s", gotPath, gotBody)
	}

	reg := heterov1.NodeRegistration{NodeID: "moark-c500-elastic-1", URL: "http://c500:8000", Vendor: "metax", GPUModel: "MetaX-C500-64G", Region: "cn-east", Preemptible: true}
	if err := c.RegisterNode(context.Background(), srv.URL, reg); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	if gotPath != "/admin/nodes/register" {
		t.Fatalf("RegisterNode hit %s", gotPath)
	}
	var decoded heterov1.NodeRegistration
	if err := json.Unmarshal([]byte(gotBody), &decoded); err != nil || decoded != reg {
		t.Fatalf("registration payload = %s (err=%v)", gotBody, err)
	}
}

// /health is liveness since the serving-mode fix: 200 with serving_mode and ready in the body, also for
// an offline backend. The control plane must read the state from the body, and an agent that
// predates the ready field is judged on serving_mode alone.
func TestHTTPClientReadsBackendStateFromHealthBody(t *testing.T) {
	cases := []struct {
		name      string
		body      string
		want      BackendState
		wantReady bool
	}{
		{"offline backend is a 200 with ready=false", `{"status":"ok","serving_mode":"offline","ready":false}`, BackendState{ServingMode: "offline", Ready: false, ReadyReported: true}, true},
		{"online but engine loading", `{"status":"ok","serving_mode":"online","ready":false,"not_ready_reason":"upstream vLLM engine not ready"}`, BackendState{ServingMode: "online", Ready: false, ReadyReported: true}, true},
		{"online and ready", `{"status":"ok","serving_mode":"online","ready":true}`, BackendState{ServingMode: "online", Ready: true, ReadyReported: true}, true},
		{"legacy agent without ready field", `{"status":"ok","serving_mode":"online"}`, BackendState{ServingMode: "online", Ready: true}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/health" || r.Method != http.MethodGet {
					t.Errorf("expected GET /health, got %s %s", r.Method, r.URL.Path)
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			got, err := NewHTTPClient().GetBackendState(context.Background(), srv.URL)
			if err != nil || got != tc.want {
				t.Fatalf("GetBackendState = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestHTTPClientNodeRegistered(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/backends" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"backends":[{"endpoint":{"node_id":"moark-c500-mock"}},{"endpoint":{"node_id":"moark-c500-elastic-1"}}]}`))
	}))
	defer srv.Close()
	c := NewHTTPClient()
	if ok, err := c.NodeRegistered(context.Background(), srv.URL, "moark-c500-elastic-1"); err != nil || !ok {
		t.Fatalf("elastic backend must be found, ok=%v err=%v", ok, err)
	}
	if ok, err := c.NodeRegistered(context.Background(), srv.URL, "colab-a100-mock"); err != nil || ok {
		t.Fatalf("an absent node must not be found, ok=%v err=%v", ok, err)
	}
}

func TestGatewayReadback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"backends":[{"endpoint":{"node_id":"n","url":"http://a"},"healthy":true,"ready":true,"serving_mode":"online","circuit_open":true}]}`)
	}))
	defer srv.Close()
	for _, url := range []string{"http://a/", "http://other"} {
		ok, route, err := NewHTTPClient().GatewayState(context.Background(), srv.URL, heterov1.NodeRegistration{NodeID: "n", URL: url})
		if err != nil || route || ok != (url == "http://a/") {
			t.Fatal(ok, route, err)
		}
	}
}

func TestHTTPClientSurfacesNon2xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":"node unreachable"}`, http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	err := NewHTTPClient().SetServingMode(context.Background(), srv.URL, ModeOffline)
	if err == nil || !strings.Contains(err.Error(), "status=503") || !strings.Contains(err.Error(), "node unreachable") {
		t.Fatalf("expected 503 error with body, got %v", err)
	}
}

func TestHTTPClientHonoursContextCancel(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer func() { close(release); srv.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-ctx.Done()
	}()
	errCh := make(chan error, 1)
	go func() { errCh <- NewHTTPClient().SetServingMode(ctx, srv.URL, ModeOnline) }()
	cancel()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatalf("expected error on canceled context")
		}
	case <-time.After(time.Second):
		t.Fatalf("canceled call did not return")
	}
}

func TestManagedEngineSignature(t *testing.T) {
	t.Setenv("ENGINE_CONTROL_TOKEN", "test")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		mac := hmac.New(sha256.New, []byte("test"))
		mac.Write(raw)
		if r.URL.Path != "/admin/engine" || r.Header.Get("X-Engine-Signature") != hex.EncodeToString(mac.Sum(nil)) {
			t.Error("invalid engine command")
		}
	}))
	defer srv.Close()
	if err := NewHTTPClient().SetEngine(context.Background(), srv.URL, EngineCommand{Mode: "offline"}); err != nil {
		t.Fatal(err)
	}
}
