package router

import (
	"context"
	"fmt"
	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRealProbeIgnoresSimulation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			fmt.Fprint(w, `{"mode":"nvidia","sim_rtt_ms":600}`)
			return
		}
		fmt.Fprint(w, "hetero_node_rtt_ms 900")
	}))
	defer srv.Close()
	reg := NewDiscoveryRegistry([]config.BackendEndpoint{{URL: srv.URL}}, time.Hour)
	reg.PollAll(context.Background())
	b := reg.Snapshot()[0]
	if b.RTTSource != "http_health" || b.RTTMs != b.ProbeMs || b.ProbeMs <= 0 {
		t.Fatal(b)
	}
	b.TCPRTTMs = 10
	b.updateRTT(healthPayload{}, 100)
	b.TCPRTTMs = 20
	b.updateRTT(healthPayload{}, 100)
	if b.RTTMs != 12 || b.RTTSource != "tcp_info" {
		t.Fatal(b)
	}
	b.updateRTT(healthPayload{Mode: "mock"}, 99)
	if b.RTTMs != 99 || b.RTTSource != "mock" {
		t.Fatal(b)
	}
}
