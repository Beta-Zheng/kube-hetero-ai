// Package main 启动推理网关和账单写入协程。
package main

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/config"
	"github.com/charm/kube-hetero-ai/gateway/internal/meter"
	"github.com/charm/kube-hetero-ai/gateway/internal/proxy"
	"github.com/charm/kube-hetero-ai/gateway/internal/router"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

func main() {
	cfg := config.Load()
	scorer, err := router.NewScorerWithout(cfg.RoutingOmitFactor)
	if err != nil {
		log.Fatal(err)
	}
	scorer.SetUnitPrices(cfg.GPUUnitPrices)
	scorer.SetKVThreshold(cfg.RoutingKVThreshold)
	if scorer.OmittedFactor() != "" {
		log.Printf("auto routing experiment: omitted factor %s", scorer.OmittedFactor())
	}
	if cfg.PostgresDSN == "" {
		log.Fatal("POSTGRES_DSN environment variable is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		PoolSize:     64,
		MinIdleConns: 8,
	})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping failed (%s): %v", cfg.RedisAddr, err)
	}

	redisMeter := meter.NewRedisMeter(rdb)
	ledger, err := meter.NewLedger(ctx, cfg.PostgresDSN, redisMeter)
	if err != nil {
		log.Fatalf("postgres ledger init failed: %v", err)
	}
	defer ledger.Close()

	// 收到退出信号后，仍在处理的请求可能提交账单。等 HTTP 服务停止后再取消消费协程。
	writerCtx, stopWriter := context.WithCancel(context.Background())
	writerDone := make(chan struct{})
	go func() { defer close(writerDone); ledger.RunFlushLoop(writerCtx) }()

	registry := router.NewDiscoveryRegistry(cfg.Backends, cfg.PollInterval)
	registry.SetRecoveryPolicy(router.RecoveryPolicy{
		Cooldown: cfg.CircuitCooldown, HalfOpen: cfg.HalfOpen,
		MaxMetricsAge: cfg.MaxMetricsAge, StrictMetrics: cfg.StrictMetrics,
	})
	scorer.SetPrefixTTL(cfg.PrefixTTL)
	// 预先为已配置后端初始化零值计数器序列，使 Grafana 在首条请求前呈现 0 基线而非 "No data"。
	proxy.PrimeMetrics(cfg.Backends)

	var gpuAllocationSynced func() bool
	if cfg.GPUAllocationWatch {
		restCfg, err := rest.InClusterConfig()
		if err != nil {
			log.Printf("gpuallocation watch disabled (in-cluster config unavailable): %v", err)
		} else if dynClient, err := dynamic.NewForConfig(restCfg); err != nil {
			log.Printf("gpuallocation watch disabled (dynamic client init failed): %v", err)
		} else {
			syncer := router.NewGPUAllocationSyncer(
				dynClient,
				cfg.GPUAllocationNamespace,
				registry,
				cfg.Backends,
				func(ep config.BackendEndpoint) {
					proxy.PrimeMetrics([]config.BackendEndpoint{ep})
				},
			)
			gpuAllocationSynced = syncer.Synced
			if err := syncer.Start(ctx, 10*time.Second); err != nil {
				log.Printf("gpuallocation initial sync warning (namespace=%s): %v", cfg.GPUAllocationNamespace, err)
			} else {
				log.Printf("gpuallocation informer synced (namespace=%s, backends=%d)", cfg.GPUAllocationNamespace, len(registry.Snapshot()))
			}
		}
	}

	go registry.Start(ctx)

	handler := proxy.NewHandler(cfg, registry, scorer, redisMeter, ledger)
	handler.SetGPUAllocationSynced(gpuAllocationSynced)

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", handler.Healthz)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/v1/models", handler.ListModels)
	r.POST("/v1/chat/completions", handler.ChatCompletions)
	r.GET("/admin/backends", handler.AdminBackends)
	r.POST("/admin/nodes/register", handler.AdminRegisterNode)
	r.POST("/admin/tenants/:tenant_id/quota", handler.AdminUpsertTenantQuota)

	// ReadHeaderTimeout 限制请求头读取时间，缓解慢连接（slowloris）占用连接资源。
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("KubeHetero-AI gateway listening on %s", cfg.ListenAddr)
		// Shutdown 会让 ListenAndServe 返回 http.ErrServerClosed。
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("gateway server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down gateway...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown: %v", err)
		if err := srv.Close(); err != nil {
			log.Printf("close remaining connections: %v", err)
		}
	}
	stopWriter()
	<-writerDone
	drainCtx, stopDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopDrain()
	if err := ledger.Drain(drainCtx); err != nil {
		log.Printf("ledger drain incomplete, replay on restart: %v", err)
	}
}
