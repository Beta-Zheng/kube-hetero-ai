package router

import (
	"strings"
	"testing"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
)

// sampleBackends 构造两个典型候选：低 RTT 的 MetaX C500 与高 RTT 的 NVIDIA A100，
// 用于覆盖异构打分的主要分支。
func sampleBackends() []BackendState {
	return []BackendState{
		{
			Endpoint: config.BackendEndpoint{
				NodeID:   "moark-c500-mock",
				Vendor:   "metax",
				GPUModel: "MetaX-C500-64G",
			},
			Healthy:      true,
			SlotMode:     "online",
			VRAMTotalGB:  64,
			RTTMs:        30,
			ServedModels: []string{"Qwen3.5-9B", "Qwen3-4B", "Qwen3.8-27B-W8A8"},
		},
		{
			Endpoint: config.BackendEndpoint{
				NodeID:      "colab-a100-mock",
				Vendor:      "nvidia",
				GPUModel:    "NVIDIA-A100-80G",
				Preemptible: true,
			},
			Healthy:      true,
			SlotMode:     "online",
			VRAMTotalGB:  80,
			RTTMs:        180,
			ServedModels: []string{"Qwen3.5-9B", "Qwen3-4B", "Qwen3.8-27B"},
		},
	}
}

// TestScorerShortRealtimePrefersLowRTTC500 验证短上下文实时请求倾向低 RTT 节点。
func TestScorerShortRealtimePrefersLowRTTC500(t *testing.T) {
	s := NewScorer()
	dec, err := s.Select(sampleBackends(), RouteRequest{
		Model:        "Qwen3.5-9B",
		PromptTokens: 256,
		SLA:          "realtime",
		Policy:       "auto",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if dec.Selected.Endpoint.NodeID != "moark-c500-mock" {
		t.Fatalf("expected moark-c500-mock for low-RTT short request, got %s", dec.Selected.Endpoint.NodeID)
	}
}

// TestScorerOverloadedC500OverflowsToA100 验证高 KV 占用与排队会使低 RTT 节点代价反超，
// 流量溢出到 A100。
func TestScorerOverloadedC500OverflowsToA100(t *testing.T) {
	s := NewScorer()
	backends := sampleBackends()
	backends[0].KVCacheUsagePerc = 0.92
	backends[0].Waiting = 12

	dec, err := s.Select(backends, RouteRequest{
		Model:        "Qwen3.5-9B",
		PromptTokens: 256,
		SLA:          "realtime",
		Policy:       "auto",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if dec.Selected.Endpoint.NodeID != "colab-a100-mock" {
		t.Fatalf("expected overflow to colab-a100-mock when C500 KV=0.92 waiting=12, got %s", dec.Selected.Endpoint.NodeID)
	}
}

// 27B 模型未标注量化格式时要求 56 GB，W8A8 版本要求 34 GB。
func TestPredicateFilters27BByVRAMAndQuantization(t *testing.T) {
	s := NewScorer()
	backends := sampleBackends()
	backends[1].VRAMTotalGB = 40
	backends[1].Endpoint.GPUModel = "NVIDIA-A100-40G"
	backends[1].ServedModels = []string{"Qwen3.5-9B", "Qwen3.8-27B"}

	if _, err := s.Select(backends, RouteRequest{Model: "Qwen3.8-27B", PromptTokens: 128}); err == nil {
		t.Fatalf("expected 40G A100 to be filtered out for 27B BF16")
	}

	decW8, err := s.Select(backends, RouteRequest{Model: "Qwen3.8-27B-W8A8", PromptTokens: 128})
	if err != nil {
		t.Fatalf("unexpected error for W8A8 on 64G C500: %v", err)
	}
	if decW8.Selected.Endpoint.NodeID != "moark-c500-mock" {
		t.Fatalf("expected moark-c500-mock for W8A8, got %s", decW8.Selected.Endpoint.NodeID)
	}
}

// TestScorerLongContextAndPrefixAffinity 验证长上下文偏向 prefill 更快的 A100，
// 以及记录前缀亲和后相同前缀的请求会被粘到该节点。
func TestScorerLongContextAndPrefixAffinity(t *testing.T) {
	s := NewScorer()
	backends := sampleBackends()

	decLong, err := s.Select(backends, RouteRequest{
		Model:        "Qwen3.5-9B",
		PromptTokens: 6000,
		Policy:       "auto",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decLong.Selected.Endpoint.NodeID != "colab-a100-mock" {
		t.Fatalf("expected colab-a100-mock for long context prefill, got %s", decLong.Selected.Endpoint.NodeID)
	}

	prefixKey := ComputePrefixKey("Qwen3.5-9B", "system", "you are a scheduling expert")
	s.RecordPrefixAffinity(prefixKey, "colab-a100-mock")
	decHit, err := s.Select(backends, RouteRequest{
		Model:        "Qwen3.5-9B",
		PromptTokens: 4096,
		PrefixKey:    prefixKey,
		Policy:       "auto",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !decHit.PrefixHit || decHit.Selected.Endpoint.NodeID != "colab-a100-mock" {
		t.Fatalf("expected prefix hit on colab-a100-mock, got hit=%v node=%s", decHit.PrefixHit, decHit.Selected.Endpoint.NodeID)
	}
}

// A3B 指每次推理激活的参数量。路由仍按 35B 模型筛选节点。
func TestSelectRejects32GBFor35BMoE(t *testing.T) {
	s := NewScorer()
	backends := []BackendState{
		{
			Endpoint:     config.BackendEndpoint{NodeID: "c500-32g", Vendor: "metax", GPUModel: "MetaX-C500-32G"},
			Healthy:      true,
			SlotMode:     "online",
			VRAMTotalGB:  32,
			RTTMs:        15,
			ServedModels: []string{"Qwen4-35B-A3B", "Qwen3.5-9B"},
		},
		{
			Endpoint:     config.BackendEndpoint{NodeID: "a100-40g", Vendor: "nvidia", GPUModel: "NVIDIA-A100-40G"},
			Healthy:      true,
			SlotMode:     "online",
			VRAMTotalGB:  40,
			RTTMs:        120,
			ServedModels: []string{"Qwen4-35B-A3B", "Qwen4-35B-A3B-BF16", "Qwen4-35B-A3B-BF16-FULL"},
		},
	}

	for _, model := range []string{"Qwen4-35B-A3B", "Qwen4-35B-A3B-BF16"} {
		dec, err := s.Select(backends, RouteRequest{Model: model, PromptTokens: 512})
		if err != nil {
			t.Fatalf("expected 40G A100 to serve %s, got err: %v", model, err)
		}
		if dec.Selected.Endpoint.NodeID != "a100-40g" {
			t.Fatalf("expected 32G node to be filtered out for %s, got %s", model, dec.Selected.Endpoint.NodeID)
		}
	}

	if _, err := s.Select(backends, RouteRequest{Model: "Qwen4-35B-A3B-BF16-FULL", PromptTokens: 512}); err == nil {
		t.Fatalf("expected 40G A100 to be filtered out for Qwen4-35B-A3B-BF16-FULL (requires >=80GB)")
	}
}

func TestDeploymentOverridesModelFallback(t *testing.T) {
	for model, want := range map[string]float64{"Qwen4-35B-A3B": 36, "35B-INT8": 56, "35b-fp8": 56, "35B-Q4_K_M.gguf": 36, "3B": 9, "13B": 8, "1.3B": 8, "32B": 56, "32B-INT8": 34, "32B-Q40": 56} {
		if got := requiredVRAMGB(model); got != want {
			t.Errorf("%s got %v want %v", model, got, want)
		}
	}
	const model = "test-35B"
	b := BackendState{Healthy: true, SlotMode: "online", ServedModels: []string{model}, VRAMTotalGB: 32, Deployments: map[string]ModelDeployment{model: {RequiredVRAMGB: 28, Offload: "cpu"}}}
	check := func(want int) {
		t.Helper()
		if got := len(FilterEligible([]BackendState{b}, model)); got != want {
			t.Fatal(b, got)
		}
	}
	check(1)
	b.Deployments[model] = ModelDeployment{RequiredVRAMGB: 64}
	b.VRAMTotalGB = 40
	check(0)
	b.VRAMTotalGB = 0
	check(1)
	b.SlotMode = "offline"
	check(0)
	b.SlotMode = "online"
	b.Healthy = false
	check(0)
	b.Healthy = true
	b.ServedModels = []string{"other"}
	check(0)
}

func TestPrefixScope(t *testing.T) {
	text := strings.Repeat("a", 512)
	k := ComputePrefixKey("m", "system", text)
	for _, other := range []string{ComputePrefixKey("m", "system", text+"b"), ComputePrefixKey("n", "system", text), ComputePrefixKey("m", "user", text), ComputePrefixKey("m", "system", " "+text)} {
		if k == other {
			t.Fatal("different model, role or content shared a key")
		}
	}
	if ComputePrefixKey("m", "system", " ") != "" {
		t.Fatal("blank prefix")
	}
}

func TestPrefixCannotOffsetUnrelatedQueueDelay(t *testing.T) {
	s := NewScorer()
	a := sampleBackends()[1]
	a.Running, a.Waiting = 0, 0
	b := a
	b.Endpoint.NodeID = "busy"
	b.Waiting = 1
	s.RecordPrefixAffinity("shared", "busy")
	req := RouteRequest{Model: "Qwen3.5-9B", PromptTokens: 6000, PrefixKey: "shared", Policy: "auto"}
	for _, tc := range []struct {
		prefix int
		want   string
	}{{0, a.Endpoint.NodeID}, {12, a.Endpoint.NodeID}, {4200, "busy"}} {
		req.PrefixTokens = tc.prefix
		got, err := s.Select([]BackendState{a, b}, req)
		if err != nil || got.Selected.Endpoint.NodeID != tc.want {
			t.Fatalf("prefix=%d selected %s: %v", tc.prefix, got.Selected.Endpoint.NodeID, err)
		}
	}
	b.Waiting = 10
	if s.computeCost(b, req, true) <= s.computeCost(a, req, false) {
		t.Fatal("large queue ignored")
	}
}

func TestRoundRobinIgnoresSnapshotOrder(t *testing.T) {
	s := NewScorer()
	nodes := sampleBackends()
	for i := 0; i < 8; i++ {
		nodes[0], nodes[1] = nodes[1], nodes[0]
		d, err := s.Select(nodes, RouteRequest{Model: "Qwen3.5-9B", Policy: "round-robin"})
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"colab-a100-mock", "moark-c500-mock"}[i%2]
		if d.Selected.Endpoint.NodeID != want {
			t.Fatalf("request %d: got %s, want %s", i, d.Selected.Endpoint.NodeID, want)
		}
	}
}

func TestOmitOneRoutingFactor(t *testing.T) {
	b := sampleBackends()[1]
	b.RTTMs = 10
	b.Waiting, b.Running = 2, 1
	b.KVCacheUsagePerc = 0.85
	b.Endpoint.GPUModel = "NVIDIA-A100-80G"
	req := RouteRequest{PromptTokens: 1000, PrefixTokens: 500}
	base := NewScorer().computeCost(b, req, true)
	for factor, want := range map[string]float64{"": 0, "rtt": 12, "queue": 54, "kv": 25, "price": 18, "prefix": -25} {
		s, err := NewScorerWithout(factor)
		if err != nil {
			t.Fatal(err)
		}
		delta := base - s.computeCost(b, req, true)
		if delta-want > 1e-6 || want-delta > 1e-6 {
			t.Errorf("%s: got %f want %f", factor, delta, want)
		}
		blocked := b
		blocked.Healthy = false
		if _, err := s.Select([]BackendState{blocked}, req); err != ErrNoEligibleBackend {
			t.Fatalf("%s bypassed health check", factor)
		}
	}
	if _, err := NewScorerWithout("invalid"); err == nil {
		t.Fatal("invalid factor accepted")
	}
}

func TestScorerUsesCalibratedQwen4A100Profile(t *testing.T) {
	tpot, prefill := estimateLatencies("nvidia", "Qwen4-35B-A3B-AWQ")
	if tpot != 11.0 || prefill != 0.062 {
		t.Fatalf("got (%v, %v), want (11.0, 0.062)", tpot, prefill)
	}
	tpotDef, prefillDef := estimateLatencies("nvidia", "Qwen3.5-9B")
	if tpotDef != 18.0 || prefillDef != 0.05 {
		t.Fatalf("got (%v, %v), want (18.0, 0.05)", tpotDef, prefillDef)
	}
}
