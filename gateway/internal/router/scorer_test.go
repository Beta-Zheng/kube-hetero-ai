package router

import (
	"math"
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
			ServingMode:  "online",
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
			ServingMode:  "online",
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
	s.RecordPrefixAffinity(prefixKey, "colab-a100-mock", 0)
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
			ServingMode:  "online",
			VRAMTotalGB:  32,
			RTTMs:        15,
			ServedModels: []string{"Qwen4-35B-A3B", "Qwen3.5-9B"},
		},
		{
			Endpoint:     config.BackendEndpoint{NodeID: "a100-40g", Vendor: "nvidia", GPUModel: "NVIDIA-A100-40G"},
			Healthy:      true,
			ServingMode:  "online",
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
	b := BackendState{Healthy: true, ServingMode: "online", ServedModels: []string{model}, VRAMTotalGB: 32, Deployments: map[string]ModelDeployment{model: {RequiredVRAMGB: 28, Offload: "cpu"}}}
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
	b.ServingMode = "offline"
	check(0)
	b.ServingMode = "online"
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
	s.RecordPrefixAffinity("shared", "busy", 0)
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
	// 构造双节点对照，使每个待消融因子单独决定选路，验证关闭该因子后 Select 实际切向另一节点，
	// 避免把测试耦合到具体权重常量。
	baseNode := func(id string) BackendState {
		return BackendState{
			Endpoint:     config.BackendEndpoint{NodeID: id, Vendor: "nvidia", GPUModel: "NVIDIA-A100-80G"},
			Healthy:      true,
			ServingMode:  "online",
			VRAMTotalGB:  80,
			RTTMs:        20,
			ServedModels: []string{"m"},
		}
	}

	cases := []struct {
		factor   string
		setup    func() ([]BackendState, RouteRequest, string)
		wantFull string
		wantOmit string
	}{
		{
			factor: "rtt",
			setup: func() ([]BackendState, RouteRequest, string) {
				a, b := baseNode("low-rtt"), baseNode("high-rtt-cheaper")
				a.RTTMs, b.RTTMs = 10, 120
				a.Endpoint.GPUModel, b.Endpoint.GPUModel = "NVIDIA-A100-80G", "NVIDIA-A100-40G"
				return []BackendState{a, b}, RouteRequest{Model: "m", PromptTokens: 128}, ""
			},
			wantFull: "low-rtt",
			wantOmit: "high-rtt-cheaper",
		},
		{
			factor: "queue",
			setup: func() ([]BackendState, RouteRequest, string) {
				a, b := baseNode("idle"), baseNode("queued-low-rtt")
				a.RTTMs, b.RTTMs = 30, 20
				b.Waiting = 5
				return []BackendState{a, b}, RouteRequest{Model: "m", PromptTokens: 128}, ""
			},
			wantFull: "idle",
			wantOmit: "queued-low-rtt",
		},
		{
			factor: "kv",
			setup: func() ([]BackendState, RouteRequest, string) {
				a, b := baseNode("low-kv"), baseNode("high-kv-low-rtt")
				a.RTTMs, b.RTTMs = 30, 20
				b.KVCacheUsagePerc = 0.95
				return []BackendState{a, b}, RouteRequest{Model: "m", PromptTokens: 128}, ""
			},
			wantFull: "low-kv",
			wantOmit: "high-kv-low-rtt",
		},
		{
			factor: "price",
			setup: func() ([]BackendState, RouteRequest, string) {
				a, b := baseNode("cheap"), baseNode("expensive-low-rtt")
				a.Endpoint.GPUModel, b.Endpoint.GPUModel = "NVIDIA-A100-40G", "NVIDIA-A100-80G"
				a.RTTMs, b.RTTMs = 22, 20
				return []BackendState{a, b}, RouteRequest{Model: "m", PromptTokens: 128}, ""
			},
			wantFull: "cheap",
			wantOmit: "expensive-low-rtt",
		},
		{
			factor: "prefix",
			setup: func() ([]BackendState, RouteRequest, string) {
				a, b := baseNode("cached-owner"), baseNode("fresh-low-rtt")
				a.RTTMs, b.RTTMs = 30, 20
				return []BackendState{a, b}, RouteRequest{Model: "m", PromptTokens: 2000, PrefixTokens: 1500, PrefixKey: "k1"}, "cached-owner"
			},
			wantFull: "cached-owner",
			wantOmit: "fresh-low-rtt",
		},
	}

	for _, tc := range cases {
		full := NewScorer()
		omitted, err := NewScorerWithout("  " + strings.ToUpper(tc.factor) + " ")
		if err != nil {
			t.Fatalf("%s: %v", tc.factor, err)
		}
		if omitted.OmittedFactor() != tc.factor {
			t.Fatalf("got normalized factor %q, want %q", omitted.OmittedFactor(), tc.factor)
		}
		backends, req, owner := tc.setup()
		if owner != "" {
			full.RecordPrefixAffinity(req.PrefixKey, owner, 0)
			omitted.RecordPrefixAffinity(req.PrefixKey, owner, 0)
		}
		dFull, err := full.Select(backends, req)
		if err != nil || dFull.Selected.Endpoint.NodeID != tc.wantFull {
			t.Fatalf("%s full: got %s (err=%v), want %s", tc.factor, dFull.Selected.Endpoint.NodeID, err, tc.wantFull)
		}
		dOmit, err := omitted.Select(backends, req)
		if err != nil || dOmit.Selected.Endpoint.NodeID != tc.wantOmit {
			t.Fatalf("%s omitted: got %s (err=%v), want %s", tc.factor, dOmit.Selected.Endpoint.NodeID, err, tc.wantOmit)
		}
		// 关闭任意评分项都不允许绕过健康检查。
		blocked := backends[0]
		blocked.Healthy = false
		if _, err := omitted.Select([]BackendState{blocked}, req); err != ErrNoEligibleBackend {
			t.Fatalf("%s bypassed health check", tc.factor)
		}
	}
	if _, err := NewScorerWithout("invalid"); err == nil {
		t.Fatal("invalid factor accepted")
	}
}

func TestScorerUsesDeploymentLatencyOverrides(t *testing.T) {
	// 未声明实测时延时，即使模型名含 35B 也不走 MoE 特判，避免误估稠密 35B 或不同卡型。
	plainNVIDIA := BackendState{
		Endpoint: config.BackendEndpoint{NodeID: "n1", Vendor: "NVIDIA", GPUModel: "NVIDIA-L4-24G"},
	}
	if tpot, prefill := estimateLatencies(plainNVIDIA, "Dense-35B-BF16"); tpot != 18.0 || prefill != 0.05 {
		t.Fatalf("undeclared 35B on NVIDIA got (%v, %v), want fallback (18.0, 0.05)", tpot, prefill)
	}
	plainMetaX := BackendState{
		Endpoint: config.BackendEndpoint{NodeID: "m1", Vendor: "MetaX", GPUModel: "MetaX-C500-64G"},
	}
	if tpot, prefill := estimateLatencies(plainMetaX, "Qwen4-35B-A3B"); tpot != 26.0 || prefill != 0.09 {
		t.Fatalf("undeclared 35B on MetaX got (%v, %v), want fallback (26.0, 0.09)", tpot, prefill)
	}

	// 同厂商、同模型名、不同卡型通过 MODEL_DEPLOYMENTS 上报各自实测 TPOT 后，Select 应优先选实测更快的卡。
	fastA100 := BackendState{
		Endpoint:     config.BackendEndpoint{NodeID: "a100-cudagraph", Vendor: "nvidia", GPUModel: "NVIDIA-A100-80G"},
		Healthy:      true,
		ServingMode:  "online",
		VRAMTotalGB:  80,
		RTTMs:        20,
		Waiting:      4,
		ServedModels: []string{"Qwen4-35B-A3B-AWQ"},
		Deployments:  map[string]ModelDeployment{"Qwen4-35B-A3B-AWQ": {RequiredVRAMGB: 36, TPOTMs: 11.0, PrefillMsPerTok: 0.062}},
	}
	slowEager := BackendState{
		Endpoint:     config.BackendEndpoint{NodeID: "a100-eager", Vendor: "nvidia", GPUModel: "NVIDIA-A100-80G"},
		Healthy:      true,
		ServingMode:  "online",
		VRAMTotalGB:  80,
		RTTMs:        20,
		Waiting:      4,
		ServedModels: []string{"Qwen4-35B-A3B-AWQ"},
		Deployments:  map[string]ModelDeployment{"Qwen4-35B-A3B-AWQ": {RequiredVRAMGB: 36, TPOTMs: 115.0, PrefillMsPerTok: 0.062}},
	}
	dec, err := NewScorer().Select([]BackendState{slowEager, fastA100}, RouteRequest{Model: "Qwen4-35B-A3B-AWQ", PromptTokens: 512})
	if err != nil || dec.Selected.Endpoint.NodeID != "a100-cudagraph" {
		t.Fatalf("expected faster calibrated deployment, got %s (err=%v)", dec.Selected.Endpoint.NodeID, err)
	}

	// 非法/非正值覆盖必须安全回退。
	bad := plainNVIDIA
	bad.Deployments = map[string]ModelDeployment{"m": {RequiredVRAMGB: 16, TPOTMs: -1, PrefillMsPerTok: 0}}
	if tpot, prefill := estimateLatencies(bad, "m"); tpot != 18.0 || prefill != 0.05 {
		t.Fatalf("invalid override got (%v, %v), want fallback (18.0, 0.05)", tpot, prefill)
	}
}

func TestScorerConfigurableUnitPricesAndKVThreshold(t *testing.T) {
	s := NewScorer()

	// 默认价格表包含 MetaX-C500-32G (0.45) < MetaX-C500-64G (0.60)。
	c500_32 := BackendState{
		Endpoint:     config.BackendEndpoint{NodeID: "c500-32", Vendor: "metax", GPUModel: "MetaX-C500-32G"},
		Healthy:      true,
		ServingMode:  "online",
		VRAMTotalGB:  32,
		RTTMs:        20,
		ServedModels: []string{"m"},
	}
	c500_64 := c500_32
	c500_64.Endpoint.NodeID = "c500-64"
	c500_64.Endpoint.GPUModel = "MetaX-C500-64G"
	c500_64.VRAMTotalGB = 64

	dec, err := s.Select([]BackendState{c500_64, c500_32}, RouteRequest{Model: "m", PromptTokens: 128})
	if err != nil || dec.Selected.Endpoint.NodeID != "c500-32" {
		t.Fatalf("default price: got %s (err=%v), want c500-32", dec.Selected.Endpoint.NodeID, err)
	}

	// SetUnitPrices 支持覆盖已有型号与新增型号，并忽略非法值。
	s.SetUnitPrices(map[string]float64{
		"MetaX-C500-32G": 5.0,
		"Custom-GPU-16G": 0.1,
		"MetaX-C500-64G": -1.0,
		"Bad-NaN":        math.NaN(),
		"Bad-Inf":        math.Inf(1),
		"   ":            0.2,
	})
	dec, err = s.Select([]BackendState{c500_64, c500_32}, RouteRequest{Model: "m", PromptTokens: 128})
	if err != nil || dec.Selected.Endpoint.NodeID != "c500-64" {
		t.Fatalf("overridden price: got %s (err=%v), want c500-64", dec.Selected.Endpoint.NodeID, err)
	}

	custom := c500_32
	custom.Endpoint.NodeID = "custom-16"
	custom.Endpoint.GPUModel = "Custom-GPU-16G"
	dec, err = s.Select([]BackendState{c500_64, custom}, RouteRequest{Model: "m", PromptTokens: 128})
	if err != nil || dec.Selected.Endpoint.NodeID != "custom-16" {
		t.Fatalf("custom model price: got %s (err=%v), want custom-16", dec.Selected.Endpoint.NodeID, err)
	}

	// SetKVThreshold 下调阈值至 0.50 后，KV=0.60 节点触发二次惩罚并让位于低 KV 节点。
	kvHigh := BackendState{
		Endpoint:         config.BackendEndpoint{NodeID: "kv-60", Vendor: "nvidia", GPUModel: "NVIDIA-A100-80G"},
		Healthy:          true,
		ServingMode:      "online",
		VRAMTotalGB:      80,
		RTTMs:            20,
		KVCacheUsagePerc: 0.60,
		ServedModels:     []string{"m"},
	}
	kvLow := kvHigh
	kvLow.Endpoint.NodeID = "kv-10"
	kvLow.RTTMs = 25
	kvLow.KVCacheUsagePerc = 0.10

	// 默认阈值 0.75 下，kv-60 无惩罚且 RTT 更低。
	dec, err = s.Select([]BackendState{kvLow, kvHigh}, RouteRequest{Model: "m", PromptTokens: 128})
	if err != nil || dec.Selected.Endpoint.NodeID != "kv-60" {
		t.Fatalf("default kv threshold: got %s (err=%v), want kv-60", dec.Selected.Endpoint.NodeID, err)
	}

	// 非法阈值必须被忽略，不破坏当前行为。
	s.SetKVThreshold(0)
	s.SetKVThreshold(1.0)
	s.SetKVThreshold(math.NaN())
	dec, err = s.Select([]BackendState{kvLow, kvHigh}, RouteRequest{Model: "m", PromptTokens: 128})
	if err != nil || dec.Selected.Endpoint.NodeID != "kv-60" {
		t.Fatalf("invalid kv threshold altered behavior: got %s (err=%v), want kv-60", dec.Selected.Endpoint.NodeID, err)
	}

	s.SetKVThreshold(0.50)
	dec, err = s.Select([]BackendState{kvLow, kvHigh}, RouteRequest{Model: "m", PromptTokens: 128})
	if err != nil || dec.Selected.Endpoint.NodeID != "kv-10" {
		t.Fatalf("lowered kv threshold: got %s (err=%v), want kv-10", dec.Selected.Endpoint.NodeID, err)
	}
}
