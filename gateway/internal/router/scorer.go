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

var ErrNoEligibleBackend = errors.New("no healthy backend satisfies model and hardware predicates")

// RouteRequest describes the scheduling attributes of an incoming inference request.
type RouteRequest struct {
	Model        string
	PromptTokens int
	SLA          string // "realtime" | "batch"
	Policy       string // "auto" | "round-robin" | "least-conn"
	PrefixKey    string
}

// RouteDecision captures the chosen backend and ordered fallback candidates.
type RouteDecision struct {
	Selected   BackendState
	Candidates []BackendState
	Score      float64
	Policy     string
	PrefixHit  bool
}

// Scorer implements predicate filtering, multi-factor compute-network scoring, and prefix affinity.
type Scorer struct {
	rrCounter  atomic.Uint64
	prefixMu   sync.RWMutex
	prefixMap  map[string]string
	unitPrices map[string]float64
}

// NewScorer initializes a Scorer with default GPU cost factors.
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

// ComputePrefixKey hashes a system/prompt prefix for sticky prefix cache affinity.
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

// RecordPrefixAffinity pins a prefix hash to the selected node ID.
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

// Select filters eligible backends and ranks them according to the requested routing policy.
func (s *Scorer) Select(backends []BackendState, req RouteRequest) (RouteDecision, error) {
	eligible := FilterEligible(backends, req.Model)
	if len(eligible) == 0 {
		return RouteDecision{}, ErrNoEligibleBackend
	}

	policy := strings.ToLower(strings.TrimSpace(req.Policy))
	if policy == "" {
		policy = "auto"
	}

	switch policy {
	case "round-robin":
		idx := int(s.rrCounter.Add(1)-1) % len(eligible)
		ordered := make([]BackendState, 0, len(eligible))
		for i := 0; i < len(eligible); i++ {
			ordered = append(ordered, eligible[(idx+i)%len(eligible)])
		}
		return RouteDecision{Selected: ordered[0], Candidates: ordered, Score: 0, Policy: policy}, nil

	case "least-conn":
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

func (s *Scorer) lookupPrefixOwner(prefixKey string) string {
	if prefixKey == "" {
		return ""
	}
	s.prefixMu.RLock()
	defer s.prefixMu.RUnlock()
	return s.prefixMap[prefixKey]
}

func (s *Scorer) computeCost(b BackendState, req RouteRequest, prefixHit bool) float64 {
	// Dynamic weights per project-proposal.md §5.2
	w1, w2, w3, w4, w5 := 1.2, 1.0, 2500.0, 15.0, 35.0
	if req.PromptTokens > 2048 || strings.EqualFold(req.SLA, "batch") {
		w1, w2, w3, w4, w5 = 0.12, 1.2, 2000.0, 8.0, 120.0
	}

	estTPOT := 26.0
	prefillMsPerTok := 0.09
	if strings.EqualFold(b.Endpoint.Vendor, "nvidia") {
		estTPOT = 18.0
		prefillMsPerTok = 0.05
	}

	queueDelay := float64(b.Waiting+b.Running)*estTPOT + float64(req.PromptTokens)*prefillMsPerTok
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

// FilterEligible removes unhealthy slots, unserved models, and insufficient VRAM nodes.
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

func requiredVRAMGB(model string) float64 {
	m := strings.ToLower(model)
	quantized := strings.Contains(m, "w8a8") ||
		strings.Contains(m, "int8") ||
		strings.Contains(m, "int4") ||
		strings.Contains(m, "awq") ||
		strings.Contains(m, "gptq")

	switch {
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
