package router

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// ErrNoEligibleBackend 表示没有健康后端同时满足模型服务能力与硬件门槛，
// 代理层据此返回 503 而不是把请求发给不合格节点。
var ErrNoEligibleBackend = errors.New("no healthy backend satisfies model and hardware predicates")

// RouteRequest 描述一次推理请求的调度属性。
// SLA 取 "realtime" 或 "batch"；Policy 取 "auto" / "round-robin" / "least-conn"。
type RouteRequest struct {
	Model        string
	PromptTokens int
	SLA          string // "realtime" | "batch"
	Policy       string // "auto" | "round-robin" | "least-conn"
	PrefixKey    string
}

// RouteDecision 承载选中的后端及按优先级排序的备选列表。
// Candidates 供代理层做失败切换；Score 与 PrefixHit 用于观测打分结果。
type RouteDecision struct {
	Selected   BackendState
	Candidates []BackendState
	Score      float64
	Policy     string
	PrefixHit  bool
}

// Scorer 实现谓词过滤、多因子计算/网络打分与前缀亲和。
// rrCounter 用原子自增实现无锁轮询；prefixMap 记录前缀到节点的粘性映射。
type Scorer struct {
	rrCounter  atomic.Uint64
	prefixMu   sync.RWMutex
	prefixMap  map[string]string
	unitPrices map[string]float64
}

// NewScorer 创建评分器并初始化默认 GPU 单价因子。
// 未列出的 GPU 型号在 computeCost 中回退到单价 1.0。
func NewScorer() *Scorer {
	return &Scorer{
		prefixMap: make(map[string]string),
		unitPrices: map[string]float64{
			"MetaX-C500-64G":  0.6,
			"NVIDIA-A100-40G": 0.8,
			"NVIDIA-A100-80G": 1.2,
		},
	}
}

// ComputePrefixKey 对系统/提示词前缀做哈希，生成用于粘性前缀缓存的键。
// 只取前 512 字节并截取 SHA-256 的前 8 字节：前缀相同的请求能命中同一节点缓存，
// 同时又避免把整段长提示词存进内存。
func ComputePrefixKey(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	if len(text) > 512 {
		text = text[:512]
	}
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:8])
}

// RecordPrefixAffinity 把前缀哈希绑定到选中的节点，实现会话级粘性路由。
// 注意潜在竞态：并发成功的请求可能覆盖同一前缀的归属，以最后一次成功为准。
// 映射超过 4096 条时整体清空，防止长期运行下内存无界增长。
func (s *Scorer) RecordPrefixAffinity(prefixKey, nodeID string) {
	if prefixKey == "" || nodeID == "" {
		return
	}
	s.prefixMu.Lock()
	defer s.prefixMu.Unlock()
	if len(s.prefixMap) > 4096 {
		s.prefixMap = make(map[string]string)
	}
	s.prefixMap[prefixKey] = nodeID
}

// Select 先过滤出合格后端，再按路由策略排序返回选中节点与备选列表。
// 未知策略统一回落到 auto 多因子打分，避免配置拼写错误导致无后端可用。
func (s *Scorer) Select(backends []BackendState, req RouteRequest) (RouteDecision, error) {
	eligible := FilterEligible(backends, req.Model)
	if len(eligible) == 0 {
		return RouteDecision{}, ErrNoEligibleBackend
	}

	// 策略名大小写与空白不敏感，空值按 auto 处理。
	policy := strings.ToLower(strings.TrimSpace(req.Policy))
	if policy == "" {
		policy = "auto"
	}

	switch policy {
	case "round-robin":
		// 原子自增后取模，构造从起始位置轮转的有序候选，天然无锁且线程安全。
		idx := int(s.rrCounter.Add(1)-1) % len(eligible)
		ordered := make([]BackendState, 0, len(eligible))
		for i := 0; i < len(eligible); i++ {
			ordered = append(ordered, eligible[(idx+i)%len(eligible)])
		}
		return RouteDecision{Selected: ordered[0], Candidates: ordered, Score: 0, Policy: policy}, nil

	case "least-conn":
		// 优先选在途请求最少的节点；持平时用 RTT 打破僵局。
		sort.SliceStable(eligible, func(i, j int) bool {
			li := eligible[i].Running + eligible[i].Waiting
			lj := eligible[j].Running + eligible[j].Waiting
			if li != lj {
				return li < lj
			}
			return eligible[i].RTTMs < eligible[j].RTTMs
		})
		score := float64(eligible[0].Running + eligible[0].Waiting)
		return RouteDecision{Selected: eligible[0], Candidates: eligible, Score: score, Policy: policy}, nil

	default:
		// auto：先查前缀归属，再对每个候选计算综合代价（越低越优）。
		type scoredItem struct {
			state     BackendState
			cost      float64
			prefixHit bool
		}
		owner := s.lookupPrefixOwner(req.PrefixKey)
		items := make([]scoredItem, 0, len(eligible))
		for _, b := range eligible {
			hit := owner != "" && owner == b.Endpoint.NodeID
			c := s.computeCost(b, req, hit)
			items = append(items, scoredItem{state: b, cost: c, prefixHit: hit})
		}
		sort.SliceStable(items, func(i, j int) bool {
			return items[i].cost < items[j].cost
		})
		ordered := make([]BackendState, len(items))
		for i, it := range items {
			ordered[i] = it.state
		}
		return RouteDecision{
			Selected:   items[0].state,
			Candidates: ordered,
			Score:      items[0].cost,
			Policy:     "auto",
			PrefixHit:  items[0].prefixHit,
		}, nil
	}
}

// lookupPrefixOwner 查询前缀绑定的节点 ID；未命中返回空串。
func (s *Scorer) lookupPrefixOwner(prefixKey string) string {
	if prefixKey == "" {
		return ""
	}
	s.prefixMu.RLock()
	defer s.prefixMu.RUnlock()
	return s.prefixMap[prefixKey]
}

// computeCost 计算候选节点的综合代价，值越小越优先。
// 五项代价依次为：RTT、队列等待、KV 缓存超阈值的二次惩罚、GPU 单价、前缀命中奖励（负项）。
// 长上下文或 batch 请求会降低 RTT 权重、提高前缀奖励，偏向吞吐与缓存命中而非低延迟。
func (s *Scorer) computeCost(b BackendState, req RouteRequest, prefixHit bool) float64 {
	// 权重取值参见 project-proposal.md §5.2。
	w1, w2, w3, w4, w5 := 1.2, 1.0, 2500.0, 15.0, 35.0
	if req.PromptTokens > 2048 || strings.EqualFold(req.SLA, "batch") {
		w1, w2, w3, w4, w5 = 0.12, 1.2, 2000.0, 8.0, 120.0
	}

	// 按厂商使用不同的 TPOT/prefill 经验值，使异构硬件的队列时延估计更贴近实际。
	estTPOT := 26.0
	prefillMsPerTok := 0.09
	if strings.EqualFold(b.Endpoint.Vendor, "nvidia") {
		estTPOT = 18.0
		prefillMsPerTok = 0.05
	}

	queueDelay := float64(b.Waiting+b.Running)*estTPOT + float64(req.PromptTokens)*prefillMsPerTok
	// KV 缓存超过 75% 才计入惩罚，且用平方放大拥堵节点的代价。
	kvExcess := math.Max(0, b.KVCacheUsagePerc-0.75)
	unitCost := s.unitPrices[b.Endpoint.GPUModel]
	if unitCost == 0 {
		unitCost = 1.0
	}
	hitBonus := 0.0
	if prefixHit {
		hitBonus = 1.0
	}

	return w1*b.RTTMs + w2*queueDelay + w3*(kvExcess*kvExcess) + w4*unitCost - w5*hitBonus
}

// FilterEligible 过滤掉不健康/非 online、未提供目标模型以及显存不足的节点。
// 显存判断是保守的：仅当节点上报了 VRAMTotalGB 且小于门槛时才剔除，未知显存不拦。
func FilterEligible(backends []BackendState, model string) []BackendState {
	minVRAM := requiredVRAMGB(model)
	out := make([]BackendState, 0, len(backends))
	for _, b := range backends {
		if !b.Healthy || b.SlotMode != "online" {
			continue
		}
		if !b.ServesModel(model) {
			continue
		}
		if b.VRAMTotalGB > 0 && b.VRAMTotalGB < minVRAM {
			continue
		}
		out = append(out, b)
	}
	return out
}

// requiredVRAMGB 根据模型名估算最低显存需求（GB）。
// 量化后缀（w8a8/int8/int4/awq/gptq）可显著降低 27B/32B 模型的门槛，
// 从而让量化模型能被 64G 卡承载，避免误判导致无节点可用。
func requiredVRAMGB(model string) float64 {
	m := strings.ToLower(model)
	quantized := strings.Contains(m, "w8a8") ||
		strings.Contains(m, "fp8") ||
		strings.Contains(m, "int8") ||
		strings.Contains(m, "int4") ||
		strings.Contains(m, "awq") ||
		strings.Contains(m, "gptq") ||
		strings.Contains(m, "q4")

	switch {
	// 35b 必须排在 4b/3b 之前，避免 "Qwen4-35B-A3B" 因含 "3b" 子串被误判为 9GB 小模型。
	// 默认门槛设为 36GB：拦截 32GB 节点，同时兼容 40GB A100 运行无后缀 AWQ 或 BF16 CPU-MoE 混卸；
	// 仅显式声明全显存半精度（-bf16-full / -fp16）或 8-bit（-w8a8 / -fp8）时抬高门槛。
	case strings.Contains(m, "35b"):
		if strings.Contains(m, "bf16-full") || strings.Contains(m, "fp16") {
			return 80
		}
		if strings.Contains(m, "w8a8") || strings.Contains(m, "fp8") {
			return 56
		}
		return 36
	case strings.Contains(m, "27b") || strings.Contains(m, "32b"):
		if quantized {
			return 34
		}
		return 56
	case strings.Contains(m, "9b") || strings.Contains(m, "8b") || strings.Contains(m, "7b"):
		return 20
	case strings.Contains(m, "4b") || strings.Contains(m, "3b"):
		return 9
	default:
		return 8
	}
}
