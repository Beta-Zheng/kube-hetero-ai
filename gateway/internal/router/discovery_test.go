package router

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
)

// The agent's /health is liveness-only since the slot-mode fix: it answers 200 with slot and upstream
// state in the body. Routability is therefore decided by the body, not the status code.
func TestPollDerivesRoutabilityFromBody(t *testing.T) {
	cases := []struct {
		name        string
		healthBody  string
		wantHealthy bool
		wantReady   bool
	}{
		{
			name:        "slot offline is not routable although /health is 200",
			healthBody:  `{"status":"ok","node_id":"n1","slot_mode":"offline","ready":false}`,
			wantHealthy: false,
			wantReady:   false,
		},
		{
			name:        "slot online but upstream engine not ready is not routable",
			healthBody:  `{"status":"ok","node_id":"n1","slot_mode":"online","ready":false,"not_ready_reason":"upstream vLLM engine not ready"}`,
			wantHealthy: false,
			wantReady:   false,
		},
		{
			name:        "slot online and ready is routable",
			healthBody:  `{"status":"ok","node_id":"n1","slot_mode":"online","ready":true}`,
			wantHealthy: true,
			wantReady:   true,
		},
		{
			name:        "agent predating the ready field stays routable on slot_mode alone",
			healthBody:  `{"status":"ok","node_id":"n1","slot_mode":"online"}`,
			wantHealthy: true,
			wantReady:   true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/health":
					_, _ = w.Write([]byte(tc.healthBody))
				case "/metrics":
					_, _ = w.Write([]byte("# no series\n"))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			reg := NewDiscoveryRegistry([]config.BackendEndpoint{{NodeID: "n1", URL: srv.URL}}, time.Second)
			reg.PollAll(context.Background())

			got := reg.Snapshot()
			if len(got) != 1 {
				t.Fatalf("backends = %d, want 1", len(got))
			}
			if got[0].Healthy != tc.wantHealthy || got[0].Ready != tc.wantReady {
				t.Fatalf("healthy=%v ready=%v, want healthy=%v ready=%v", got[0].Healthy, got[0].Ready, tc.wantHealthy, tc.wantReady)
			}
			if got[0].LastError != "" {
				t.Fatalf("a 200 /health must not be recorded as a failure, last_error=%q", got[0].LastError)
			}
		})
	}
}

// A real agent failure (process dead -> connection refused) must still count as a failure so the
// circuit breaker keeps working after liveness stopped signalling slot state.
func TestPollUnreachableBackendRecordsFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close() // nothing listens on the port any more

	reg := NewDiscoveryRegistry([]config.BackendEndpoint{{NodeID: "n1", URL: url}}, time.Second)
	reg.PollAll(context.Background())

	got := reg.Snapshot()[0]
	if got.Healthy || got.Ready || got.ConsecutiveFailures != 1 || got.LastError == "" {
		t.Fatalf("unreachable backend must be unhealthy with one recorded failure, got %+v", got)
	}
}
