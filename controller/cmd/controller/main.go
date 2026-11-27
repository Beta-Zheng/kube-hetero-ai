package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/charm/kube-hetero-ai/controller/internal/bridge"
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	pollMs, _ := strconv.Atoi(getEnv("POLL_INTERVAL_MS", "2000"))
	if pollMs < 500 {
		pollMs = 500
	}

	cfg := bridge.Config{
		Namespace:       getEnv("KUBE_NAMESPACE", "kube-hetero-ai"),
		LeaseDeployment: getEnv("LEASE_DEPLOYMENT", "online-slot-lease"),
		JobLabel:        getEnv("OFFLINE_JOB_LABEL", "hetero.ai/workload=offline-batch"),
		GatewayURL:      getEnv("GATEWAY_URL", "http://gateway.kube-hetero-ai.svc.cluster.local:8080"),
		Slot1AgentURL:   getEnv("SLOT1_AGENT_URL", "http://mock-a100.kube-hetero-ai.svc.cluster.local:8000"),
		Slot1Node: bridge.NodeRegistration{
			NodeID:      getEnv("SLOT1_NODE_ID", "moark-c500-slot1"),
			URL:         getEnv("SLOT1_AGENT_URL", "http://mock-a100.kube-hetero-ai.svc.cluster.local:8000"),
			Vendor:      getEnv("SLOT1_VENDOR", "metax"),
			GPUModel:    getEnv("SLOT1_GPU_MODEL", "MetaX-C500-64G"),
			Region:      getEnv("SLOT1_REGION", "cn-east"),
			Preemptible: true,
		},
		PollInterval: time.Duration(pollMs) * time.Millisecond,
		ListenAddr:   getEnv("LISTEN_ADDR", ":8090"),
	}

	kubeClient, err := bridge.NewInClusterKubeClient()
	if err != nil {
		log.Fatalf("in-cluster k8s client init failed: %v", err)
	}
	httpClient := bridge.NewHTTPClient()
	ctrl := bridge.NewController(cfg, kubeClient, httpClient, httpClient)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		ticker := time.NewTicker(cfg.PollInterval)
		defer ticker.Stop()
		for {
			if err := ctrl.ReconcileOnce(ctx); err != nil {
				log.Printf("reconcile error: %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/metrics", ctrl.MetricsHandler)

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("Slot-Bridge Controller listening on %s (lease=%s/%s)", cfg.ListenAddr, cfg.Namespace, cfg.LeaseDeployment)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
