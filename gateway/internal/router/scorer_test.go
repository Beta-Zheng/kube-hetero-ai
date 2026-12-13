package router

import (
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

// TestPredicateFilters27BByVRAMAndQuantization 验证 27B 模型按显存与量化后缀过滤：
// 40G A100 承载不了 BF16 27B，而 W8A8 量化版可以落在 64G C500 上。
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

	prefixKey := ComputePrefixKey("system: you are a scheduling expert")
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

// TestPredicate35BNotHijackedBy3BAndFilters32GNodes 验证 Qwen4-35B-A3B 不会被 "-a3b" 中的 "3b" 误判为 9GB 模型：
// 32GB 节点必须被拦截，而 40GB A100（运行 AWQ 或 BF16 CPU-MoE 混卸）必须正常放行；全显存半精度后缀则要求 >=80GB。
func TestPredicate35BNotHijackedBy3BAndFilters32GNodes(t *testing.T) {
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
