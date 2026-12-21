package proxy

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func stageCounts(t *testing.T) map[string]uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]uint64)
	for _, f := range families {
		if f.GetName() != "hetero_gateway_stage_duration_seconds" {
			continue
		}
		for _, m := range f.Metric {
			if len(m.Label) != 1 || m.Label[0].GetName() != "stage" {
				t.Fatalf("unexpected stage dimensions: %v", m.Label)
			}
			counts[m.Label[0].GetValue()] = m.GetHistogram().GetSampleCount()
		}
	}
	return counts
}

func TestStageDurationsRespectRequestBoundaries(t *testing.T) {
	up := newFakeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		sseHeader(w)
		fmt.Fprint(w, sseContent("hi"), sseUsage(16, 1), "data: [DONE]\n\n")
	})
	r, _, _, _ := newTestProxy(t, up)
	before := stageCounts(t)
	if got := doChat(t, r, "{").Code; got != http.StatusBadRequest {
		t.Fatalf("bad request status %d", got)
	}
	if got := doChat(t, r, chatBody).Code; got != http.StatusOK {
		t.Fatalf("valid request status %d", got)
	}
	after := stageCounts(t)
	for stage, want := range map[string]uint64{
		"request": 2, "tenant": 2, "prepare": 2, "reserve": 1,
		"route": 1, "lock_wait": 1, "score": 1, "upstream_headers": 1,
		"response_body": 1, "settle": 1,
	} {
		if got := after[stage] - before[stage]; got != want {
			t.Errorf("%s observed %d times, want %d", stage, got, want)
		}
	}
}
