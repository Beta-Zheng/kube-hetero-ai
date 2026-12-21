// Package timing records bounded stage labels across the gateway.
// Request includes settlement. Route includes LockWait and Score.
// UpstreamHeaders counts attempts. LedgerFlush counts batches including balance reads.
package timing

import (
	"github.com/prometheus/client_golang/prometheus"
	"time"
)

var stages = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "hetero_gateway_stage_duration_seconds",
	Help:    "Elapsed gateway stage time, including failed attempts. Stages may overlap.",
	Buckets: prometheus.ExponentialBuckets(0.000001, 2, 30),
}, []string{"stage"})

func init() { prometheus.MustRegister(stages) }

type Stage struct{ observer prometheus.Observer }

func (s Stage) Since(start time.Time) {
	s.observer.Observe(time.Since(start).Seconds())
}

func (s Stage) Observe(elapsed time.Duration) {
	s.observer.Observe(elapsed.Seconds())
}

var (
	Request         = Stage{stages.WithLabelValues("request")}
	Tenant          = Stage{stages.WithLabelValues("tenant")}
	Prepare         = Stage{stages.WithLabelValues("prepare")}
	Reserve         = Stage{stages.WithLabelValues("reserve")}
	Route           = Stage{stages.WithLabelValues("route")}
	LockWait        = Stage{stages.WithLabelValues("lock_wait")}
	Score           = Stage{stages.WithLabelValues("score")}
	UpstreamHeaders = Stage{stages.WithLabelValues("upstream_headers")}
	ResponseBody    = Stage{stages.WithLabelValues("response_body")}
	Settle          = Stage{stages.WithLabelValues("settle")}
	LedgerFlush     = Stage{stages.WithLabelValues("ledger_flush")}
)
