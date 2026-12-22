package router

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
)

func TestDiscardStaleProbe(t *testing.T) {
	const online = `{"serving_mode":"online","ready":true}`
	const offline = `{"serving_mode":"offline","ready":false}`
	for _, tc := range []struct {
		name, first, next string
	}{
		{"passive failure", online, ""},
		{"address changed back", online, ""},
		{"newer offline", online, offline},
		{"late offline", offline, online},
		{"late failure", "invalid", online},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/health" {
					return
				}
				body := online
				switch calls.Add(1) {
				case 1:
					close(started)
					<-release
					body = tc.first
				case 2:
					if tc.next != "" {
						body = tc.next
					}
				}
				fmt.Fprint(w, body)
			}))
			defer srv.Close()
			ep := config.BackendEndpoint{NodeID: "n1", URL: srv.URL}
			reg := NewDiscoveryRegistry([]config.BackendEndpoint{ep}, time.Second)
			reg.client = srv.Client()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				reg.PollAll(ctx)
			}()
			select {
			case <-started:
			case <-done:
				close(release)
				t.Fatal("probe ended before /health reached the server")
			}
			switch tc.name {
			case "passive failure":
				reg.MarkUnhealthy("n1", 1, "upstream 502")
			case "address changed back":
				reg.Register(config.BackendEndpoint{NodeID: "n1", URL: srv.URL + "/other"})
				reg.Register(ep)
			default:
				reg.PollAll(ctx)
			}
			want := reg.Snapshot()[0]
			close(release)
			<-done
			if ctx.Err() != nil || want.Healthy != (tc.next == online) {
				t.Fatalf("unexpected state before stale response: %+v, ctx=%v", want, ctx.Err())
			}
			if got := reg.Snapshot()[0]; !reflect.DeepEqual(got, want) {
				t.Fatalf("stale probe changed state from %+v to %+v", want, got)
			}
			reg.PollAll(ctx)
			if got := reg.Snapshot()[0]; !got.Healthy || got.LastError != "" || got.ConsecutiveFailures != 0 {
				t.Fatalf("fresh probe failed to recover node: %+v", got)
			}
		})
	}
}

// The agent's /health is liveness-only since the serving-mode fix: it answers 200 with backend and upstream
// state in the body. Routability is therefore decided by the body, not the status code.
func TestPollDerivesRoutabilityFromBody(t *testing.T) {
	cases := []struct {
		name        string
		healthBody  string
		wantHealthy bool
		wantReady   bool
	}{
		{
			name:        "backend offline is not routable although /health is 200",
			healthBody:  `{"status":"ok","node_id":"n1","serving_mode":"offline","ready":false}`,
			wantHealthy: false,
			wantReady:   false,
		},
		{
			name:        "backend online but upstream engine not ready is not routable",
			healthBody:  `{"status":"ok","node_id":"n1","serving_mode":"online","ready":false,"not_ready_reason":"upstream vLLM engine not ready"}`,
			wantHealthy: false,
			wantReady:   false,
		},
		{
			name:        "backend online and ready is routable",
			healthBody:  `{"status":"ok","node_id":"n1","serving_mode":"online","ready":true}`,
			wantHealthy: true,
			wantReady:   true,
		},
		{
			name:        "agent predating the ready field stays routable on serving_mode alone",
			healthBody:  `{"status":"ok","node_id":"n1","serving_mode":"online"}`,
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
// circuit breaker keeps working after liveness stopped signalling serving state.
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

func TestConcurrentPollSnapshotSelectAndMarkUnhealthy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`{"status":"ok","node_id":"n1","serving_mode":"online","ready":true,"gpu_model":"MetaX-C500-64G","vendor":"metax","vram_total_gb":64,"served_models":["Qwen3.5-9B"],"model_deployments":{"Qwen3.5-9B":{"required_vram_gb":24,"offload":"cpu"}}}`))
		case "/metrics":
			_, _ = w.Write([]byte("hetero_node_rtt_ms 18\nvllm:num_requests_running 1\nvllm:num_requests_waiting 0\nvllm:gpu_cache_usage_perc 0.2\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	reg := NewDiscoveryRegistry([]config.BackendEndpoint{
		{NodeID: "n1", URL: srv.URL, Vendor: "metax", GPUModel: "MetaX-C500-64G"},
	}, 50*time.Millisecond)
	reg.PollAll(context.Background())
	first := reg.Snapshot()[0]
	if first.Deployments["Qwen3.5-9B"].Offload != "cpu" {
		t.Fatal(first)
	}
	delete(first.Deployments, "Qwen3.5-9B")
	if reg.Snapshot()[0].Deployments["Qwen3.5-9B"].RequiredVRAMGB != 24 {
		t.Fatal("snapshot shared model deployments")
	}
	scorer := NewScorer()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				switch (id + i) % 4 {
				case 0:
					reg.PollAll(context.Background())
				case 1:
					snap := reg.Snapshot()
					_, _ = scorer.Select(snap, RouteRequest{
						Model:        "Qwen3.5-9B",
						PromptTokens: 128,
						SLA:          "realtime",
						Policy:       "auto",
						PrefixKey:    fmt.Sprintf("pk-%d", i%5),
					})
				case 2:
					scorer.RecordPrefixAffinity(fmt.Sprintf("pk-%d", i%5), "n1", 1)
				case 3:
					reg.MarkUnhealthy("n1", 1, "simulated transient")
				}
			}
		}(g)
	}
	wg.Wait()

	reg.PollAll(context.Background())
	snap := reg.Snapshot()
	if len(snap) != 1 || !snap[0].Healthy || !snap[0].Ready {
		t.Fatalf("expected n1 to recover to healthy after final PollAll, got %+v", snap)
	}
}

func TestProbeInvalidEndpointAndMetricsStatus(t *testing.T) {
	ep := config.BackendEndpoint{NodeID: "test", URL: "http://[invalid"}
	reg := NewDiscoveryRegistry([]config.BackendEndpoint{ep}, time.Hour)
	reg.PollAll(context.Background())
	if b := reg.Snapshot()[0]; b.ConsecutiveFailures != 1 || b.LastError == "" || b.Healthy {
		t.Fatal(b)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			fmt.Fprint(w, `{"serving_mode":"online","ready":true}`)
			return
		}
		w.WriteHeader(503)
	}))
	defer srv.Close()
	ep.URL = srv.URL
	reg.Register(ep)
	reg.PollAll(context.Background())
	if b := reg.Snapshot()[0]; b.ConsecutiveFailures != 0 || !b.ProbeHealthy || b.MetricsValid || b.MetricsError != "metrics status 503" || b.Healthy {
		t.Fatal(b)
	}
}

func TestOfflineVisibleBeforeMetricsFinish(t *testing.T) {
	metricsStarted := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			close(metricsStarted)
			select {
			case <-release:
			case <-r.Context().Done():
			}
			w.WriteHeader(503)
			return
		}
		select {
		case <-metricsStarted:
		case <-r.Context().Done():
			return
		}
		fmt.Fprint(w, `{"serving_mode":"offline","ready":false}`)
	}))
	defer srv.Close()
	ep := config.BackendEndpoint{NodeID: "n", URL: srv.URL}
	reg := NewDiscoveryRegistry([]config.BackendEndpoint{ep}, time.Second)
	reg.mu.Lock()
	b := reg.backends["n"]
	b.Healthy, b.Ready, b.ServingMode = true, true, "online"
	reg.mu.Unlock()
	finished := make(chan struct{})
	go func() { defer close(finished); reg.PollAll(context.Background()) }()
	deadline := time.Now().Add(time.Second)
	for reg.Snapshot()[0].Healthy && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	early := reg.Snapshot()[0]
	close(release)
	<-finished
	final := reg.Snapshot()[0]
	if early.Healthy || early.Ready || early.ServingMode != "offline" || early.LastError != "" || final.Healthy || final.LastError != "metrics status 503" {
		t.Fatal(early, final)
	}
}

func TestParseMetricsSupportsVLLMV1KVCache(t *testing.T) {
	parsed := parsePrometheusMetrics(`
vllm:num_requests_running{model_name="qwen"} 2
vllm:num_requests_waiting{model_name="qwen"} 1
vllm:kv_cache_usage_perc{model_name="qwen"} 0.82
vllm:gpu_cache_usage_perc{model_name="qwen"} 0.40
vllm:kv_cache_usage_perc{model_name="bad"} NaN
`)
	if parsed.running != 2 || parsed.waiting != 1 || parsed.kvUsage != 0.82 {
		t.Fatalf("unexpected parsed metrics: %+v", parsed)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			fmt.Fprint(w, `{"mode":"metax","proxy_enabled":true,"serving_mode":"online","ready":true,"served_models":["qwen"]}`)
			return
		}
		fmt.Fprint(w, "hetero_gpu_sample_real 1\nvllm:num_requests_running 0\nvllm:num_requests_waiting 0\nvllm:kv_cache_usage_perc{model_name=\"qwen\"} 0.85\n")
	}))
	defer srv.Close()

	reg := NewDiscoveryRegistry([]config.BackendEndpoint{{NodeID: "n1", URL: srv.URL}}, time.Hour)
	reg.PollAll(context.Background())
	if got := reg.Snapshot()[0]; got.KVCacheUsagePerc != 0.85 || !got.KVObserved || !got.RealGPU {
		t.Fatalf("KVCacheUsagePerc = %v, want 0.85", got)
	}
}

func TestTelemetryDistinguishesZeroFromMissing(t *testing.T) {
	for _, name := range []string{"vllm:kv_cache_usage_perc", "vllm_kv_cache_usage_perc", "vllm:gpu_cache_usage_perc", "vllm_gpu_cache_usage_perc"} {
		m := parsePrometheusMetrics(name + "{model=\"test model\"} 0 123456789\nhetero_gpu_sample_real 1")
		if !m.kvObserved || !m.realGPU || m.kvUsage != 0 {
			t.Fatalf("%s: %+v", name, m)
		}
	}
	for _, bad := range []string{"NaN", "-1", "1.5", "+Inf", "bad"} {
		m := parsePrometheusMetrics("vllm:kv_cache_usage_perc " + bad)
		if m.kvObserved || m.realGPU {
			t.Fatal(m)
		}
	}
}
