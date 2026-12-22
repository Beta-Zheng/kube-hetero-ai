package router

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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
	PrefixTokens int // 首条消息的估算长度，不包含后续消息。
}

// RouteScore 记录加权后的分项。轮询没有分值，least-conn 只使用在途请求数。
type RouteScore struct {
	Generation      uint64  `json:"endpoint_generation"`
	Version         uint64  `json:"state_version"`
	AgeMs           int64   `json:"telemetry_age_ms"`
	MetricsValid    bool    `json:"metrics_valid"`
	LoadObserved    bool    `json:"load_observed"`
	ProbeMs         float64 `json:"health_probe_ms"`
	NetworkMs       float64 `json:"tcp_rtt_ms,omitempty"`
	ObservedRunning int     `json:"observed_running"`
	LocalInflight   int     `json:"local_inflight"`
	Node            string  `json:"node"`
	Source          string  `json:"rtt_source"`
	RTTMs           float64 `json:"rtt_ms"`
	Running         int     `json:"running"`
	Waiting         int     `json:"waiting"`
	RealGPU         bool    `json:"real_gpu"`
	KVObserved      bool    `json:"kv_observed"`
	KVUsage         float64 `json:"kv_usage"`
	RTT             float64 `json:"rtt"`
	Queue           float64 `json:"queue"`
	Prefill         float64 `json:"prefill"`
	KV              float64 `json:"kv"`
	Price           float64 `json:"price"`
	PrefixDiscount  float64 `json:"prefix_discount"`
	Total           float64 `json:"total"`
}

func telemetry(b BackendState) RouteScore {
	age := int64(-1)
	if !b.LastMetricsAt.IsZero() {
		age = time.Since(b.LastMetricsAt).Milliseconds()
	}
	return RouteScore{
		Generation: b.EndpointGeneration, Version: b.StateVersion, AgeMs: age, MetricsValid: b.MetricsValid,
		LoadObserved: b.LoadObserved,
		ProbeMs:      b.ProbeMs, NetworkMs: b.TCPRTTMs, Source: b.RTTSource, RTTMs: b.RTTMs,
		ObservedRunning: b.Running, LocalInflight: b.LocalInflight,
		Node: b.Endpoint.NodeID, Running: b.effectiveRunning(), Waiting: b.Waiting,
		RealGPU: b.RealGPU, KVObserved: b.KVObserved, KVUsage: b.KVCacheUsagePerc}
}

func baselineDecision(nodes []BackendState, policy string) RouteDecision {
	scores := make([]RouteScore, len(nodes))
	for i, b := range nodes {
		scores[i] = telemetry(b)
		if policy == "least-conn" {
			scores[i].Total = float64(b.effectiveRunning() + b.Waiting)
		}
	}
	return RouteDecision{Selected: nodes[0], Candidates: nodes, Score: scores[0].Total, Scores: scores, Policy: policy}
}

// Candidates 按尝试顺序排列。PrefixHit 只表示前缀匹配，无法确认缓存是否命中。
type RouteDecision struct {
	Excluded   map[string]string
	Selected   BackendState
	Candidates []BackendState
	Score      float64
	Scores     []RouteScore
	Policy     string
	PrefixHit  bool
}

// rrCounter 用原子自增实现轮询。读写 prefixMap 时必须持有 prefixMu。
type Scorer struct {
	omitted     string
	rrCounter   atomic.Uint64
	prefixMu    sync.RWMutex
	prefixMap   map[string]*list.Element
	prefixLRU   list.List
	prefixTTL   time.Duration
	kvThreshold float64
	unitPrices  map[string]float64
}

// 每次对照只移除一个评分项，健康、模型和显存筛选始终执行。
func NewScorerWithout(factor string) (*Scorer, error) {
	s := NewScorer()
	norm := strings.ToLower(strings.TrimSpace(factor))
	switch norm {
	case "", "rtt", "queue", "kv", "price", "prefix", "local":
		s.omitted = norm
	default:
		return nil, fmt.Errorf("invalid ROUTING_OMIT_FACTOR %q", factor)
	}
	return s, nil
}

func (s *Scorer) OmittedFactor() string { return s.omitted }

// 未列出的 GPU 型号在 computeCost 中回退到单价 1.0。
func NewScorer() *Scorer {
	return &Scorer{
		prefixMap:   make(map[string]*list.Element),
		kvThreshold: 0.75,
		unitPrices: map[string]float64{
			"MetaX-C500-32G":  0.45,
			"MetaX-C500-64G":  0.6,
			"NVIDIA-A100-40G": 0.8,
			"NVIDIA-A100-80G": 1.2,
		},
	}
}

// SetUnitPrices 合并自定义 GPU 相对单价，仅在初始化阶段调用。非正或非有限值会被忽略。
func (s *Scorer) SetUnitPrices(overrides map[string]float64) {
	for model, price := range overrides {
		model = strings.TrimSpace(model)
		if model == "" || price <= 0 || math.IsNaN(price) || math.IsInf(price, 0) {
			continue
		}
		s.unitPrices[model] = price
	}
}

// SetKVThreshold 设置 KV 缓存二次惩罚阈值（0 < threshold < 1），仅在初始化阶段调用。
func (s *Scorer) SetKVThreshold(threshold float64) {
	if threshold > 0 && threshold < 1 && !math.IsNaN(threshold) {
		s.kvThreshold = threshold
	}
}

// 同一模型的首条消息完全相同时才复用路由记录。保留空白，避免合并不同模板输入。
func ComputePrefixKey(model, role, text string) string {
	if strings.TrimSpace(text) == "" {
		return ""
	}
	h := sha256.New()
	for _, field := range []string{model, role, text} {
		fmt.Fprintf(h, "%d:%s", len(field), field)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

type prefixEntry struct {
	key, node  string
	generation uint64
	at         time.Time
}

// 仅在初始化评分器时配置。零值表示仅按容量和实例版本淘汰。
func (s *Scorer) SetPrefixTTL(ttl time.Duration) { s.prefixTTL = ttl }

func (s *Scorer) RecordPrefixAffinity(key, node string, generation uint64) {
	if key == "" || node == "" {
		return
	}
	s.prefixMu.Lock()
	defer s.prefixMu.Unlock()
	entry := prefixEntry{key, node, generation, time.Now()}
	if e := s.prefixMap[key]; e != nil {
		e.Value = entry
		s.prefixLRU.MoveToFront(e)
		return
	}
	if s.prefixLRU.Len() >= 4096 {
		old := s.prefixLRU.Back()
		delete(s.prefixMap, old.Value.(prefixEntry).key)
		s.prefixLRU.Remove(old)
	}
	s.prefixMap[key] = s.prefixLRU.PushFront(entry)
}

func (s *Scorer) lookupPrefixOwner(key string) prefixEntry {
	if key == "" {
		return prefixEntry{}
	}
	s.prefixMu.Lock()
	defer s.prefixMu.Unlock()
	e := s.prefixMap[key]
	if e == nil {
		return prefixEntry{}
	}
	entry := e.Value.(prefixEntry)
	if s.prefixTTL > 0 && time.Since(entry.at) >= s.prefixTTL {
		delete(s.prefixMap, key)
		s.prefixLRU.Remove(e)
		return prefixEntry{}
	}
	s.prefixLRU.MoveToFront(e)
	return entry
}

func (b BackendState) effectiveRunning() int {
	if b.ignoreLocal {
		return b.Running
	}
	// 上报样本可能已包含网关发出的请求，直接求和会重复计数。
	return max(b.Running, b.LocalInflight)
}

// Select 先过滤出合格后端，再按路由策略排序返回选中节点与备选列表。
// 未指定策略或策略名无法识别时使用 auto。
func (s *Scorer) Select(backends []BackendState, req RouteRequest) (RouteDecision, error) {
	return s.rank(FilterEligible(backends, req.Model), req)
}

// eligible 由调用方独占，按策略原地排序。
func (s *Scorer) rank(eligible []BackendState, req RouteRequest) (RouteDecision, error) {
	if s.omitted == "local" {
		for i := range eligible {
			eligible[i].ignoreLocal = true
		}
	}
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
		// 快照来自 map，同一组节点的遍历顺序可能在两次请求之间变化。
		sort.Slice(eligible, func(i, j int) bool { return eligible[i].Endpoint.NodeID < eligible[j].Endpoint.NodeID })
		idx := int((s.rrCounter.Add(1) - 1) % uint64(len(eligible)))
		ordered := make([]BackendState, 0, len(eligible))
		for i := 0; i < len(eligible); i++ {
			ordered = append(ordered, eligible[(idx+i)%len(eligible)])
		}
		return baselineDecision(ordered, policy), nil

	case "least-conn":
		// 优先选在途请求最少的节点；请求数相同时选 RTT 较低的节点。
		sort.SliceStable(eligible, func(i, j int) bool {
			li := eligible[i].effectiveRunning() + eligible[i].Waiting
			lj := eligible[j].effectiveRunning() + eligible[j].Waiting
			if li != lj {
				return li < lj
			}
			if eligible[i].RTTMs == eligible[j].RTTMs {
				return eligible[i].Endpoint.NodeID < eligible[j].Endpoint.NodeID
			}
			return eligible[i].RTTMs < eligible[j].RTTMs
		})
		return baselineDecision(eligible, policy), nil

	default:
		// auto：先查前缀归属，再对每个候选计算综合代价（越低越优）。
		type scoredItem struct {
			index     int
			cost      RouteScore
			prefixHit bool
		}
		owner := s.lookupPrefixOwner(req.PrefixKey)
		items := make([]scoredItem, 0, len(eligible))
		for idx, b := range eligible {
			hit := owner.node != "" && owner.node == b.Endpoint.NodeID && owner.generation == b.EndpointGeneration
			c := s.score(b, req, hit)
			items = append(items, scoredItem{index: idx, cost: c, prefixHit: hit})
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].cost.Total == items[j].cost.Total {
				return items[i].cost.Node < items[j].cost.Node
			}
			return items[i].cost.Total < items[j].cost.Total
		})
		scores := make([]RouteScore, len(items))
		ordered := make([]BackendState, len(items))
		for i, it := range items {
			ordered[i] = eligible[it.index]
			scores[i] = it.cost
		}
		return RouteDecision{
			Selected:   ordered[0],
			Candidates: ordered,
			Score:      scores[0].Total,
			Scores:     scores,
			Policy:     "auto",
			PrefixHit:  items[0].prefixHit,
		}, nil
	}
}

func (s *Scorer) computeCost(b BackendState, req RouteRequest, prefixHit bool) float64 {
	return s.score(b, req, prefixHit).Total
}

// score 计算候选节点的综合代价，值越小越优先。
// 五项代价依次为：RTT、队列等待、KV 缓存超阈值的二次惩罚、GPU 单价、前缀匹配时扣除的分值。
// 长上下文或 batch 请求会降低 RTT 权重、提高前缀匹配的权重。
func (s *Scorer) score(b BackendState, req RouteRequest, prefixHit bool) RouteScore {
	// 权重取值参见 project-proposal.md §5.2。
	w1, w2, w3, w4, w5 := 1.2, 1.0, 2500.0, 15.0, 35.0
	if req.PromptTokens > 2048 || strings.EqualFold(req.SLA, "batch") {
		w1, w2, w3, w4, w5 = 0.12, 1.2, 2000.0, 8.0, 120.0
	}

	estTPOT, prefillMsPerTok := estimateLatencies(b, req.Model)

	waitDelay := float64(b.Waiting+b.effectiveRunning()) * estTPOT
	prefillDelay := float64(req.PromptTokens) * prefillMsPerTok
	// 排队等待与当前请求的预填充拆开；关闭 queue 仅忽略排队等待，保留异构硬件本身的预填充耗时差异。
	switch s.omitted {
	case "rtt":
		w1 = 0
	case "queue":
		waitDelay = 0
	case "kv":
		w3 = 0
	case "price":
		w4 = 0
	case "prefix":
		w5 = 0
	}
	// KV 缓存超过阈值才计入惩罚，且用平方放大拥堵节点的代价。
	kvExcess := math.Max(0, b.KVCacheUsagePerc-s.kvThreshold)
	unitCost := s.unitPrices[b.Endpoint.GPUModel]
	if unitCost == 0 {
		unitCost = 1.0
	}
	hitBonus := 0.0
	if prefixHit {
		// 后续消息再长也不会增加可复用的前缀。奖励不超过该段的估算预填充代价。
		shared := max(0, min(req.PrefixTokens, req.PromptTokens))
		hitBonus = math.Min(w5, w2*float64(shared)*prefillMsPerTok)
	}

	cost := telemetry(b)
	cost.RTT, cost.Queue, cost.Prefill = w1*b.RTTMs, w2*waitDelay, w2*prefillDelay
	cost.KV, cost.Price, cost.PrefixDiscount = w3*kvExcess*kvExcess, w4*unitCost, hitBonus
	cost.Total = cost.RTT + cost.Queue + cost.Prefill + cost.KV + cost.Price - cost.PrefixDiscount
	return cost
}

// estimateLatencies 返回节点估算的单步解码耗时（ms/tok）与预填充斜率（ms/tok）。
// 优先采用节点在 MODEL_DEPLOYMENTS 中上报的实测标定值，避免按模型名硬编码误判稠密/MoE 或不同卡型；
// 未上报时回落到保守的厂商默认经验值。
func estimateLatencies(b BackendState, model string) (tpotMs, prefillMsPerTok float64) {
	tpotMs, prefillMsPerTok = 26.0, 0.09
	if strings.EqualFold(b.Endpoint.Vendor, "nvidia") {
		tpotMs, prefillMsPerTok = 18.0, 0.05
	}
	if spec, ok := b.Deployments[model]; ok {
		if spec.TPOTMs > 0 && !math.IsNaN(spec.TPOTMs) && !math.IsInf(spec.TPOTMs, 0) {
			tpotMs = spec.TPOTMs
		}
		if spec.PrefillMsPerTok > 0 && !math.IsNaN(spec.PrefillMsPerTok) && !math.IsInf(spec.PrefillMsPerTok, 0) {
			prefillMsPerTok = spec.PrefillMsPerTok
		}
	}
	return tpotMs, prefillMsPerTok
}

// FilterEligible 过滤掉不健康/非 online、未提供目标模型以及显存不足的节点。
// VRAMTotalGB 为零时视为未知，跳过显存检查。
func FilterEligible(backends []BackendState, model string) []BackendState {
	out := make([]BackendState, 0, len(backends))
	for _, b := range backends {
		if b.exclusion(model) == "" {
			out = append(out, b)
		}
	}
	return out
}

func (b BackendState) exclusion(model string) string {
	if !b.Routable() {
		switch {
		case b.ServingMode != "online":
			return "backend"
		case b.CircuitOpen:
			return "circuit"
		case !b.Ready:
			return "not_ready"
		case !b.ProbeHealthy:
			return "health"
		default:
			return "metrics"
		}
	}
	if !b.ServesModel(model) {
		return "model"
	}
	minVRAM := b.Deployments[model].RequiredVRAMGB
	if minVRAM <= 0 {
		minVRAM = requiredVRAMGB(model)
	}
	if b.VRAMTotalGB > 0 && b.VRAMTotalGB < minVRAM {
		return "vram"
	}
	return ""
}

// requiredVRAMGB 根据模型名估算最低显存需求（GB）。
// 阈值用于筛选候选节点，实际显存占用还取决于量化方式、CPU 卸载和上下文长度。
func requiredVRAMGB(model string) float64 {
	// 保留小数点，避免将 1.3B、13B 或 A3B 当成独立的 3B 规格。
	parts := strings.FieldsFunc(strings.TrimSuffix(strings.ToLower(model), ".gguf"), func(r rune) bool {
		return r != '.' && !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9')
	})
	var small, medium, large, moe, full, eight, four bool
	for i, part := range parts {
		switch part {
		case "3b", "4b":
			small = true
		case "7b", "8b", "9b":
			medium = true
		case "27b", "32b":
			large = true
		case "35b":
			moe = true
		case "fp16":
			full = true
		case "bf16":
			full = full || (i+1 < len(parts) && parts[i+1] == "full")
		case "w8a8", "fp8", "int8":
			eight = true
		case "int4", "q4", "awq", "gptq":
			four = true
		}
	}
	switch {
	case moe && full:
		return 80
	case moe && eight:
		return 56
	case moe:
		return 36
	case large && (four || eight):
		return 34
	case large:
		return 56
	case medium:
		return 20
	case small:
		return 9
	default:
		return 8
	}
}
