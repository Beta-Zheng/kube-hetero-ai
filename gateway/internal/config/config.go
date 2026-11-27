package config

import (
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"time"
)

// BackendEndpoint defines a static or dynamically registered inference node agent.
type BackendEndpoint struct {
	NodeID      string `json:"node_id"`
	URL         string `json:"url"`
	Vendor      string `json:"vendor"`
	GPUModel    string `json:"gpu_model"`
	Region      string `json:"region"`
	Preemptible bool   `json:"preemptible"`
}

// Config holds runtime configuration for the AI gateway.
type Config struct {
	ListenAddr           string
	RedisAddr            string
	PostgresDSN          string
	PollInterval         time.Duration
	DefaultRoutingPolicy string
	Backends             []BackendEndpoint
}

// Load reads gateway configuration from environment variables with cluster defaults.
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

	return Config{
		ListenAddr:           getEnv("LISTEN_ADDR", ":8080"),
		RedisAddr:            getEnv("REDIS_ADDR", "redis.kube-hetero-ai.svc.cluster.local:6379"),
		PostgresDSN:          getEnv("POSTGRES_DSN", "postgres://hetero:hetero_finops_2026@postgres.kube-hetero-ai.svc.cluster.local:5432/hetero_ai?sslmode=disable"),
		PollInterval:         time.Duration(pollMs) * time.Millisecond,
		DefaultRoutingPolicy: policy,
		Backends:             parseBackends(os.Getenv("BACKEND_ENDPOINTS")),
	}
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func parseBackends(raw string) []BackendEndpoint {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return []BackendEndpoint{
			{
				NodeID:      "moark-c500-mock",
				URL:         "http://mock-c500.kube-hetero-ai.svc.cluster.local:8000",
				Vendor:      "metax",
				GPUModel:    "MetaX-C500-64G",
				Region:      "cn-east",
				Preemptible: false,
			},
			{
				NodeID:      "colab-a100-mock",
				URL:         "http://mock-a100.kube-hetero-ai.svc.cluster.local:8000",
				Vendor:      "nvidia",
				GPUModel:    "NVIDIA-A100-80G",
				Region:      "us-central-spot",
				Preemptible: true,
			},
		}
	}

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
