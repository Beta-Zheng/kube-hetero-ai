// Package config 负责从环境变量加载网关运行时配置，并解析后端节点列表。
// 所有配置项均带有集群内默认值，便于在 Kubernetes 中零配置启动。
package config

import (
	"encoding/json"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

// BackendEndpoint 描述一个静态配置或运行时动态注册的推理节点 agent。
// NodeID 是注册中心中的唯一键；URL 是节点基地址（注册时会自动去除尾部斜杠）。
// Vendor / GPUModel / Region / Preemptible 为路由评分与硬件亲和过滤提供元数据。
type BackendEndpoint struct {
	NodeID          string `json:"node_id"`
	URL             string `json:"url"`
	Vendor          string `json:"vendor"`
	GPUModel        string `json:"gpu_model"`
	Region          string `json:"region"`
	ContinuousUsage bool   `json:"continuous_usage"`
	Preemptible     bool   `json:"preemptible"`
}

// Config 持有 AI 网关的运行时配置。
// PollInterval 控制后端健康探测频率；DefaultRoutingPolicy 决定未显式指定
// X-Routing-Policy 请求头时使用的默认路由策略（auto / round-robin / least-conn）。
type Config struct {
	TokenizerURLs        map[string]string
	ImageTokens          map[string]int32
	ListenAddr           string
	RedisAddr            string
	PostgresDSN          string
	PollInterval         time.Duration
	CircuitCooldown      time.Duration
	HalfOpen             bool
	StrictMetrics        bool
	MaxMetricsAge        time.Duration
	PrefixTTL            time.Duration
	DefaultRoutingPolicy   string
	RoutingOmitFactor      string
	RoutingTrace           bool
	RoutingKVThreshold     float64
	GPUUnitPrices          map[string]float64
	GPUAllocationWatch     bool
	GPUAllocationNamespace string
	Backends               []BackendEndpoint
}

// Load 从环境变量读取网关配置，未设置的项回落到集群内默认值。
// POLL_INTERVAL_MS 非法或小于 200ms 时会被忽略，防止过密探测压垮后端节点。
func Load() Config {
	pollMs := 1500
	if raw := strings.TrimSpace(os.Getenv("POLL_INTERVAL_MS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 200 {
			pollMs = v
		}
	}

	policy := strings.TrimSpace(os.Getenv("DEFAULT_ROUTING_POLICY"))
	if policy == "" {
		policy = "auto"
	}

	var urls map[string]string
	if raw := strings.TrimSpace(os.Getenv("TOKENIZER_URLS")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &urls); err != nil {
			log.Print("invalid TOKENIZER_URLS, using prompt estimates")
			urls = nil
		}
	}
	var images map[string]int32
	if raw := strings.TrimSpace(os.Getenv("IMAGE_TOKENS_PER_MODEL")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &images); err != nil {
			log.Print("invalid IMAGE_TOKENS_PER_MODEL, using default image estimate")
			images = nil
		}
	}
	var gpuPrices map[string]float64
	if raw := strings.TrimSpace(os.Getenv("GPU_UNIT_PRICES")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &gpuPrices); err != nil {
			log.Print("invalid GPU_UNIT_PRICES, using built-in defaults")
			gpuPrices = nil
		}
	}
	kvThreshold := 0.75
	if raw := strings.TrimSpace(os.Getenv("ROUTING_KV_THRESHOLD")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil && v > 0 && v < 1 {
			kvThreshold = v
		} else {
			log.Printf("invalid ROUTING_KV_THRESHOLD %q, using 0.75", raw)
		}
	}
	interval := time.Duration(pollMs) * time.Millisecond
	return Config{
		CircuitCooldown:      duration("CIRCUIT_COOLDOWN", 0),
		HalfOpen:             strings.EqualFold(getEnv("CIRCUIT_HALF_OPEN", "false"), "true"),
		StrictMetrics:        strings.EqualFold(getEnv("ROUTING_STRICT_METRICS", "false"), "true"),
		MaxMetricsAge:        duration("ROUTING_MAX_METRICS_AGE", 3*interval+1200*time.Millisecond),
		PrefixTTL:            duration("ROUTING_PREFIX_TTL", 0),
		ImageTokens:          images,
		TokenizerURLs:        urls,
		ListenAddr:           getEnv("LISTEN_ADDR", ":8080"),
		RedisAddr:            getEnv("REDIS_ADDR", "redis.kube-hetero-ai.svc.cluster.local:6379"),
		PostgresDSN:          strings.TrimSpace(os.Getenv("POSTGRES_DSN")),
		PollInterval:         interval,
		DefaultRoutingPolicy: policy,
		RoutingTrace:           strings.EqualFold(getEnv("ROUTING_TRACE", "false"), "true"),
		RoutingOmitFactor:      strings.ToLower(strings.TrimSpace(os.Getenv("ROUTING_OMIT_FACTOR"))),
		RoutingKVThreshold:     kvThreshold,
		GPUUnitPrices:          gpuPrices,
		GPUAllocationWatch:     gpuAllocationWatchEnabled(),
		GPUAllocationNamespace: gpuAllocationNamespace(),
		Backends:               parseBackends(os.Getenv("BACKEND_ENDPOINTS")),
	}
}

func gpuAllocationWatchEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("GPU_ALLOCATION_WATCH_ENABLED"))) {
	case "true", "1", "yes":
		return true
	case "false", "0", "no":
		return false
	default:
		return strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST")) != ""
	}
}

func gpuAllocationNamespace() string {
	if ns := strings.TrimSpace(os.Getenv("GPU_ALLOCATION_NAMESPACE")); ns != "" {
		return ns
	}
	if raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		if ns := strings.TrimSpace(string(raw)); ns != "" {
			return ns
		}
	}
	return "kube-hetero-ai"
}

func duration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		log.Printf("invalid %s, using %s", key, fallback)
		return fallback
	}
	return d
}

// getEnv 读取并 trim 环境变量；值为空时返回 fallback。
func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// parseBackends 解析 BACKEND_ENDPOINTS，支持三种输入：
// 空值返回两条内置 mock 节点（MetaX C500 与 NVIDIA A100 竞价实例）；
// 以 '[' 开头按 JSON 数组解析（可携带 vendor/gpu_model/region 等完整元数据）；
// 否则按逗号分隔的 "node_id=url" 列表解析，省略 '=' 时 node_id 与 url 相同。
func parseBackends(raw string) []BackendEndpoint {
	raw = strings.TrimSpace(raw)
	// 未配置时给出可演示异构打分差异的默认节点，便于本地直接启动。
	if raw == "" {
		return []BackendEndpoint{
			{
				NodeID:          "moark-c500-mock",
				URL:             "http://mock-c500.kube-hetero-ai.svc.cluster.local:8000",
				Vendor:          "metax",
				GPUModel:        "MetaX-C500-64G",
				Region:          "cn-east",
				ContinuousUsage: true,
				Preemptible:     false,
			},
			{
				NodeID:          "colab-a100-mock",
				URL:             "http://mock-a100.kube-hetero-ai.svc.cluster.local:8000",
				Vendor:          "nvidia",
				GPUModel:        "NVIDIA-A100-80G",
				Region:          "us-central-spot",
				ContinuousUsage: true,
				Preemptible:     true,
			},
		}
	}

	// JSON 形式优先；解析失败或为空时继续降级为简写形式，避免配置错误导致服务无法启动。
	if strings.HasPrefix(raw, "[") {
		var parsed []BackendEndpoint
		if err := json.Unmarshal([]byte(raw), &parsed); err == nil && len(parsed) > 0 {
			return parsed
		}
	}

	var list []BackendEndpoint
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) == 2 {
			list = append(list, BackendEndpoint{NodeID: strings.TrimSpace(parts[0]), URL: strings.TrimSpace(parts[1])})
		} else {
			list = append(list, BackendEndpoint{NodeID: item, URL: item})
		}
	}
	return list
}
