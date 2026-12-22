package router

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
)

func testRegistry(t testing.TB, count int) *DiscoveryRegistry {
	t.Helper()
	r := NewDiscoveryRegistry(nil, time.Hour)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("n%03d", i)
		r.Register(config.BackendEndpoint{NodeID: id, URL: "http://" + id})
		r.mu.Lock()
		b := r.backends[id]
		b.ServingMode, b.Ready, b.ProbeHealthy = "online", true, true
		b.LastMetricsAt = time.Now()
		b.ServedModels = []string{"m"}
		b.Deployments = map[string]ModelDeployment{"m": {RequiredVRAMGB: 8}}
		b.publish()
		r.mu.Unlock()
	}
	return r
}

func TestBurstAdmission(t *testing.T) {
	for _, policy := range []string{"auto", "least-conn"} {
		for _, omit := range []string{"local", ""} {
			t.Run(policy+"/omit="+omit, func(t *testing.T) {
				r := testRegistry(t, 2)
				s, err := NewScorerWithout(omit)
				if err != nil {
					t.Fatal(err)
				}
				const n = 20
				start := make(chan struct{})
				results := make(chan BackendState, n)
				for i := 0; i < n; i++ {
					go func() {
						<-start
						dec, err := r.SelectAndAcquire(s, RouteRequest{Model: "m", Policy: policy})
						if err != nil {
							t.Error(err)
						}
						results <- dec.Selected
					}()
				}
				close(start)
				counts := map[string]int{}
				var held []BackendState
				for i := 0; i < n; i++ {
					b := <-results
					counts[b.Endpoint.NodeID]++
					held = append(held, b)
				}
				want := n / 2
				if omit == "local" {
					want = n
				}
				if counts["n000"] != want || counts["n001"] != n-want {
					t.Fatalf("unexpected distribution %v", counts)
				}
				t.Logf("fixed telemetry, held requests: %v", counts)
				for _, b := range held {
					r.Release(b, true)
				}
				for _, b := range r.Snapshot() {
					if b.LocalInflight != 0 {
						t.Fatal(b)
					}
				}
			})
		}
	}
}

func TestInstanceIsolation(t *testing.T) {
	r := testRegistry(t, 1)
	s := NewScorer()
	dec, err := r.SelectAndAcquire(s, RouteRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	old := dec.Selected
	ep := old.Endpoint
	r.Register(ep)
	if b := r.Snapshot()[0]; !b.Healthy || b.LocalInflight != 1 {
		t.Fatal(b)
	}
	ep.URL = "http://replacement"
	r.Register(ep)
	r.Register(old.Endpoint)
	r.MarkUnhealthy(ep.NodeID, old.EndpointGeneration, "late failure")
	r.Release(old, false)
	b := r.Snapshot()[0]
	if b.EndpointGeneration != 3 || b.Healthy || b.Ready || b.CircuitOpen || b.LastError != "" || b.LocalInflight != 0 || len(b.Deployments)+len(b.ServedModels) != 0 {
		t.Fatal(b)
	}
	if _, err = s.Select(r.Snapshot(), RouteRequest{Model: "m"}); err != ErrNoEligibleBackend {
		t.Fatal(err)
	}
}

func TestMetricsAndRecovery(t *testing.T) {
	var fail atomic.Bool
	var offline atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/health" {
			if offline.Load() {
				fmt.Fprint(w, `{"ready":false,"serving_mode":"offline"}`)
				return
			}
			fmt.Fprint(w, `{"ready":true,"served_models":["m"]}`)
			return
		}
		if fail.Load() {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, "hetero_node_requests_running 2\nhetero_node_requests_waiting 0\n")
	}))
	defer srv.Close()
	r := NewDiscoveryRegistry([]config.BackendEndpoint{{NodeID: "n", URL: srv.URL}}, time.Hour)
	r.client = srv.Client()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	poll := func() BackendState { r.PollNode(ctx, "n"); return r.Snapshot()[0] }
	r.SetRecoveryPolicy(RecoveryPolicy{MaxMetricsAge: time.Hour})
	first := poll()
	if !first.Healthy || !first.MetricsValid {
		t.Fatal(first)
	}
	fail.Store(true)
	if b := poll(); !b.Healthy || b.MetricsValid || b.LastMetricsAt != first.LastMetricsAt || b.Running != 2 || b.ConsecutiveFailures != 0 {
		t.Fatal(b)
	}
	offline.Store(true)
	if poll().Healthy {
		t.Fatal("offline backend remained routable")
	}
	offline.Store(false)
	if poll().Healthy {
		t.Fatal("stale metrics restored an offline backend")
	}
	fail.Store(false)
	if !poll().Healthy {
		t.Fatal("complete probe failed to recover backend")
	}
	fail.Store(true)
	r.SetRecoveryPolicy(RecoveryPolicy{StrictMetrics: true})
	if b := poll(); b.Healthy || !b.ProbeHealthy || b.CircuitOpen {
		t.Fatal(b)
	}
	fail.Store(false)
	r.SetRecoveryPolicy(RecoveryPolicy{HalfOpen: true, Cooldown: time.Hour})
	r.MarkUnhealthy("n", 1, "502")
	if b := poll(); !b.CircuitOpen || b.Healthy || b.HalfOpen {
		t.Fatal(b)
	}
	r.mu.Lock()
	r.backends["n"].OpenedAt = time.Now().Add(-2 * time.Hour)
	r.mu.Unlock()
	b := poll()
	if !b.HalfOpen || !b.Healthy || !b.CircuitOpen {
		t.Fatal(b)
	}
	s := NewScorer()
	acquire := func() (RouteDecision, error) { return r.SelectAndAcquire(s, RouteRequest{Model: "m"}) }
	trial, err := acquire()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := acquire(); err != ErrNoEligibleBackend {
		t.Fatal("second trial admitted")
	}
	if !r.CanForward(trial.Selected, "m") {
		t.Fatal("trial blocked by own reservation")
	}
	r.Release(trial.Selected, false)
	if !r.Snapshot()[0].CircuitOpen {
		t.Fatal("cancel closed circuit")
	}
	trial, err = acquire()
	if err != nil {
		t.Fatal(err)
	}
	r.MarkUnhealthy("n", 1, "newer failure")
	if r.CanForward(trial.Selected, "m") {
		t.Fatal("stale trial remained valid")
	}
	r.Release(trial.Selected, true)
	if b := r.Snapshot()[0]; !b.CircuitOpen || b.Healthy || b.LocalInflight != 0 {
		t.Fatal(b)
	}
	r.SetRecoveryPolicy(RecoveryPolicy{HalfOpen: true})
	poll()
	trial, err = acquire()
	if err != nil {
		t.Fatal(err)
	}
	r.Release(trial.Selected, true)
	if b := r.Snapshot()[0]; b.CircuitOpen || !b.Healthy || b.LocalInflight != 0 {
		t.Fatal(b)
	}
}

func TestNodeMetricsOverrideAliases(t *testing.T) {
	if m := parsePrometheusMetrics("hetero_node_requests_running 0\nhetero_node_requests_waiting NaN"); !m.runningObserved || m.waitingObserved {
		t.Fatal(m)
	}
	aliases := "vllm:num_requests_running{model=\"a\"} 4\nvllm:num_requests_running{model=\"b\"} 4\nvllm:num_requests_waiting 5\nvllm:kv_cache_usage_perc 0.9\n"
	node := "hetero_node_requests_running 4\nhetero_node_requests_waiting 0\nhetero_node_kv_cache_usage_ratio 0\n"
	for _, data := range []string{node + aliases, aliases + node} {
		m := parsePrometheusMetrics(data)
		if m.running != 4 || m.waiting != 0 || !m.kvObserved || m.kvUsage != 0 {
			t.Fatal(m)
		}
	}
	if m := parsePrometheusMetrics(aliases); m.running != 8 {
		t.Fatal(m)
	}
}

func TestAffinityLifetime(t *testing.T) {
	s := NewScorer()
	r := testRegistry(t, 1)
	req := RouteRequest{Model: "m", PrefixKey: "shared", PrefixTokens: 100, PromptTokens: 100}
	hit := func() bool {
		d, err := s.Select(r.Snapshot(), req)
		if err != nil {
			t.Fatal(err)
		}
		return d.PrefixHit
	}
	s.RecordPrefixAffinity(req.PrefixKey, "n000", 0)
	if hit() {
		t.Fatal("prior generation matched")
	}
	s.RecordPrefixAffinity(req.PrefixKey, "n000", 1)
	if !hit() {
		t.Fatal("missing match")
	}
	s.SetPrefixTTL(time.Hour)
	s.prefixMu.Lock()
	s.prefixMap[req.PrefixKey].Value = prefixEntry{req.PrefixKey, "n000", 1, time.Now().Add(-2 * time.Hour)}
	s.prefixMu.Unlock()
	if hit() {
		t.Fatal("expired match")
	}
}

func TestAdmissionRejectsExpiredAndOffline(t *testing.T) {
	r := testRegistry(t, 2)
	s := NewScorer()
	d, err := r.SelectAndAcquire(s, RouteRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	r.backends[d.Selected.Endpoint.NodeID].metricsDeadline = time.Now().Add(-time.Second)
	other := r.backends[d.Candidates[1].Endpoint.NodeID]
	other.ServingMode = "offline"
	other.publish()
	r.mu.Unlock()
	if r.CanForward(d.Selected, "m") {
		t.Fatal("expired telemetry admitted")
	}
	r.Release(d.Selected, false)
	if _, ok := r.AcquireFallback(d.Candidates[1], "m"); ok {
		t.Fatal("offline fallback admitted")
	}
	if _, err := r.SelectAndAcquire(s, RouteRequest{Model: "m"}); err != ErrNoEligibleBackend {
		t.Fatal(err)
	}
}

func TestPollNodeDoesNotInvalidatePeers(t *testing.T) {
	r := testRegistry(t, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/health" {
			fmt.Fprint(w, `{"ready":true}`)
		}
	}))
	defer srv.Close()
	r.Register(config.BackendEndpoint{NodeID: "n000", URL: srv.URL})
	r.PollNode(context.Background(), "n000")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.PollNode(ctx, "n001")
	for _, b := range r.Snapshot() {
		if !b.Healthy || (b.Endpoint.NodeID == "n001" && b.StateVersion != 0) {
			t.Fatal(b)
		}
	}
}

func BenchmarkSelectAndAcquire(b *testing.B) {
	for _, count := range []int{2, 32, 128} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			r := testRegistry(b, count)
			s := NewScorer()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					d, err := r.SelectAndAcquire(s, RouteRequest{Model: "m"})
					if err != nil {
						b.Error(err)
						return
					}
					r.Release(d.Selected, true)
				}
			})
		})
	}
}
