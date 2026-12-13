package proxy

import (
	"testing"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/prometheus/client_golang/prometheus"
)

// gatherCounterValue looks up a counter series by name and required labels. The boolean
// result reports whether the series was materialized at all — that is the property
// PrimeMetrics is meant to guarantee before any traffic arrives.
func gatherCounterValue(t *testing.T, name string, want map[string]string) (float64, bool) {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := make(map[string]string, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			matched := true
			for k, v := range want {
				if labels[k] != v {
					matched = false
					break
				}
			}
			if matched && m.GetCounter() != nil {
				return m.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}

func TestPrimeMetricsMaterializesZeroSeries(t *testing.T) {
	backends := []config.BackendEndpoint{
		{NodeID: "prime-node-a", GPUModel: "MetaX-C500-64G"},
		{NodeID: "prime-node-b", URL: "http://prime-b:8000", GPUModel: "NVIDIA-A100-80G"},
		{NodeID: "prime-node-c"}, // missing gpu_model must not panic or be skipped
	}
	PrimeMetrics(backends)

	for _, ep := range backends {
		nodeID := ep.NodeID
		gpuModel := ep.GPUModel
		if gpuModel == "" {
			gpuModel = "unknown"
		}
		got, ok := gatherCounterValue(t, "hetero_gateway_requests_total", map[string]string{
			"model": primedLabelValue, "node_id": nodeID, "gpu_model": gpuModel,
			"status": primedHTTPStatus, "disconnected": primedDisconnected,
		})
		if !ok {
			t.Errorf("reqCounter primed series for %s was not materialized", nodeID)
		} else if got != 0 {
			t.Errorf("reqCounter primed series for %s = %v, want 0", nodeID, got)
		}
		for _, typ := range []string{"prompt", "completion"} {
			got, ok := gatherCounterValue(t, "hetero_gateway_tokens_total", map[string]string{
				"tenant_id": primedLabelValue, "node_id": nodeID, "gpu_model": gpuModel, "type": typ,
			})
			if !ok {
				t.Errorf("tokensCounter primed series for %s/%s was not materialized", nodeID, typ)
			} else if got != 0 {
				t.Errorf("tokensCounter primed series for %s/%s = %v, want 0", nodeID, typ, got)
			}
		}
	}
}

func TestPrimeMetricsIsIdempotentAndDoesNotInflateRealTraffic(t *testing.T) {
	ep := config.BackendEndpoint{NodeID: "prime-idem", GPUModel: "Test-GPU"}
	// 同一进程可重复运行测试，只清理本用例递增的序列。
	t.Cleanup(func() { reqCounter.DeleteLabelValues(testModel, ep.NodeID, ep.GPUModel, "200", "false") })
	PrimeMetrics([]config.BackendEndpoint{ep})
	PrimeMetrics([]config.BackendEndpoint{ep})

	primedWant := map[string]string{
		"model": primedLabelValue, "node_id": ep.NodeID, "gpu_model": ep.GPUModel,
		"status": primedHTTPStatus, "disconnected": primedDisconnected,
	}
	if got, ok := gatherCounterValue(t, "hetero_gateway_requests_total", primedWant); !ok || got != 0 {
		t.Fatalf("primed reqCounter after double prime = %v (found=%v), want 0", got, ok)
	}

	// A real request on a distinct label combination must not be affected by priming.
	reqCounter.WithLabelValues(testModel, ep.NodeID, ep.GPUModel, "200", "false").Inc()
	realWant := map[string]string{
		"model": testModel, "node_id": ep.NodeID, "gpu_model": ep.GPUModel,
		"status": "200", "disconnected": "false",
	}
	if got, ok := gatherCounterValue(t, "hetero_gateway_requests_total", realWant); !ok || got != 1 {
		t.Fatalf("real reqCounter = %v (found=%v), want 1", got, ok)
	}
	if got, ok := gatherCounterValue(t, "hetero_gateway_requests_total", primedWant); !ok || got != 0 {
		t.Fatalf("primed reqCounter = %v (found=%v) after real request, want 0", got, ok)
	}
}

func TestPrimeMetricsURLFallbackAndEmptySkip(t *testing.T) {
	PrimeMetrics([]config.BackendEndpoint{
		{NodeID: "  ", URL: "  http://prime-url-fallback:8000/  "},
		{NodeID: "", URL: "   ", GPUModel: "Skipped-GPU"},
	})

	wantFallbackNode := "http://prime-url-fallback:8000"
	if got, ok := gatherCounterValue(t, "hetero_gateway_requests_total", map[string]string{
		"model": primedLabelValue, "node_id": wantFallbackNode, "gpu_model": "unknown",
		"status": primedHTTPStatus, "disconnected": primedDisconnected,
	}); !ok || got != 0 {
		t.Fatalf("fallback reqCounter = %v (found=%v), want 0", got, ok)
	}
	for _, typ := range []string{"prompt", "completion"} {
		if got, ok := gatherCounterValue(t, "hetero_gateway_tokens_total", map[string]string{
			"tenant_id": primedLabelValue, "node_id": wantFallbackNode, "gpu_model": "unknown", "type": typ,
		}); !ok || got != 0 {
			t.Fatalf("fallback tokensCounter (%s) = %v (found=%v), want 0", typ, got, ok)
		}
	}

	if _, ok := gatherCounterValue(t, "hetero_gateway_requests_total", map[string]string{
		"model": primedLabelValue, "gpu_model": "Skipped-GPU",
	}); ok {
		t.Fatalf("empty NodeID and URL should be skipped, but reqCounter series was materialized")
	}
}
