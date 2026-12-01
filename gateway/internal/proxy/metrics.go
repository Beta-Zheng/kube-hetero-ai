package proxy

import (
	"strings"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
)

// Synthetic label values for eagerly materialized baseline series. They are deliberately
// obvious so a panel legend can distinguish baseline series from real traffic.
const (
	primedLabelValue   = "__primed__"
	primedHTTPStatus   = "200"
	primedDisconnected = "false"
)

// PrimeMetrics materializes zero-valued CounterVec series for each known backend.
//
// Prometheus creates a CounterVec child only on the first WithLabelValues call, so a freshly
// started gateway exposes no hetero_gateway_requests_total / hetero_gateway_tokens_total
// series at all. Grafana's rate()-based panels then show "No data" until the first inference
// request, which is indistinguishable from a broken scrape target. Eager zero series make
// the panels render a flat zero line instead, so "no traffic" is visible and distinct from
// "no metrics".
//
// Priming is idempotent and does not affect billing or latency statistics: a primed series
// stays at zero and contributes nothing to rate() aggregates once real traffic with
// different label values arrives.
//
// ttftHist (HistogramVec) is intentionally not primed because Observe(0) would skew
// latency quantiles and averages.
func PrimeMetrics(backends []config.BackendEndpoint) {
	for _, ep := range backends {
		nodeID := strings.TrimSpace(ep.NodeID)
		if nodeID == "" {
			nodeID = strings.TrimRight(strings.TrimSpace(ep.URL), "/")
		}
		if nodeID == "" {
			continue
		}
		gpuModel := strings.TrimSpace(ep.GPUModel)
		if gpuModel == "" {
			gpuModel = "unknown"
		}
		reqCounter.WithLabelValues(primedLabelValue, nodeID, gpuModel, primedHTTPStatus, primedDisconnected).Add(0)
		tokensCounter.WithLabelValues(primedLabelValue, nodeID, gpuModel, "prompt").Add(0)
		tokensCounter.WithLabelValues(primedLabelValue, nodeID, gpuModel, "completion").Add(0)
	}
}
