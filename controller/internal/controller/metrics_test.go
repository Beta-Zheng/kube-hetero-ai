package controller

import (
	"testing"
	"time"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPersistedTransitionTiming(t *testing.T) {
	read := func(stage string) (uint64, float64) {
		var m dto.Metric
		if err := stageDuration.WithLabelValues(stage).(prometheus.Metric).Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.Histogram.GetSampleCount(), m.Histogram.GetSampleSum()
	}
	onlineCount, onlineSum := read("surge_to_online")
	readyCount, readySum := read("surge_to_ready")
	before := &heterov1.GPUAllocation{}
	before.Name = "timing-test"
	now := metav1.NewTime(time.Unix(1000, 0))
	after := before.DeepCopy()
	after.Status.Preemptions++
	after.Status.LastSwitchoverMs = 2500
	observeTransitions(before, after) // Legacy objects may have no start time.
	after.Status.SurgeRequestedAt = &now
	observeTransitions(before, after)
	observeTransitions(after, after)
	ready := after.DeepCopy()
	end := metav1.NewTime(now.Add(4 * time.Second))
	ready.Status.ReadyObservedAt = &end
	ready.Status.LastReadyMs = 4000
	observeTransitions(after, ready)
	observeTransitions(ready, ready)
	if n, s := read("surge_to_online"); n != onlineCount+1 || s != onlineSum+2.5 {
		t.Fatalf("switch count=%d sum=%f", n, s)
	}
	if n, s := read("surge_to_ready"); n != readyCount+1 || s != readySum+4 {
		t.Fatalf("ready count=%d sum=%f", n, s)
	}
}
