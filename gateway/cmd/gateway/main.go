// Package main 是 KubeHetero-AI 智能路由与 FinOps 网关的可执行入口。
// 进程按顺序完成配置加载、Redis/PostgreSQL 初始化、后端探测注册中心启动，
// 随后挂载 Gin HTTP 路由，并在收到 SIGINT/SIGTERM 时优雅关闭。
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
)

// main 负责装配并运行整个网关：先校验配置、建立 Redis 连接与 PostgreSQL 账本，
// 再在后台启动计量刷盘协程与后端健康探测协程，最后注册 HTTP 路由并阻塞等待退出信号。
// 优雅关闭阶段会给在途请求最多 5 秒的处理窗口。
func main() {
	cfg := config.Load()
	// PostgreSQL 是账单流水的持久化介质，缺失 DSN 时直接失败，避免静默丢失计量数据。
	if cfg.PostgresDSN == "" {
		log.Fatal("POSTGRES_DSN environment variable is required")
	}

	// 用信号派生 context，使后台协程能随进程退出信号一起收敛。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 预置空闲连接，降低每租户原子限流脚本的建连开销。
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		PoolSize:     64,
		MinIdleConns: 8,
	})
	defer rdb.Close()
	// 启动即探测 Redis，避免带着不可用的限流/计量依赖对外服务。
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping failed (%s): %v", cfg.RedisAddr, err)
	}

	redisMeter := meter.NewRedisMeter(rdb)
	// NewLedger 内部会预热定价与租户配额缓存，必须成功后才能承接请求。
	ledger, err := meter.NewLedger(ctx, cfg.PostgresDSN, redisMeter)
	if err != nil {
		log.Fatalf("postgres ledger init failed: %v", err)
	}
	defer ledger.Close()

	// 异步账本写入与探测都是长驻循环，放在协程中以免阻塞 HTTP 服务启动。
	writerCtx, stopWriter := context.WithCancel(context.Background())
	writerDone := make(chan struct{})
	go func() { defer close(writerDone); ledger.RunFlushLoop(writerCtx) }()

	registry := router.NewDiscoveryRegistry(cfg.Backends, cfg.PollInterval)
	go registry.Start(ctx)

	// 预先为已配置后端初始化零值计数器序列，使 Grafana 在首条请求前呈现 0 基线而非 "No data"。
	proxy.PrimeMetrics(cfg.Backends)

	scorer := router.NewScorer()
	// Handler 把配置、注册中心、评分器、计量器与账本串成完整处理链。
	handler := proxy.NewHandler(cfg, registry, scorer, redisMeter, ledger)

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	// Recovery 兜底 panic，防止单个请求异常导致整个进程退出。
	r.Use(gin.Recovery())

	// 可观测性端点：存活探针与 Prometheus 抓取入口。
	r.GET("/healthz", handler.Healthz)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	// OpenAI 兼容推理接口。
	r.GET("/v1/models", handler.ListModels)
	r.POST("/v1/chat/completions", handler.ChatCompletions)
	// FinOps / 运维管理接口：查看后端、动态注册节点、设置租户配额。
	r.GET("/admin/backends", handler.AdminBackends)
	r.POST("/admin/nodes/register", handler.AdminRegisterNode)
	r.POST("/admin/tenants/:tenant_id/quota", handler.AdminUpsertTenantQuota)

	// ReadHeaderTimeout 限制请求头读取时间，缓解慢连接（slowloris）占用连接资源。
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// 服务循环与退出信号解耦：主协程专事等待 ctx.Done()。
	go func() {
		log.Printf("KubeHetero-AI gateway listening on %s", cfg.ListenAddr)
		// ErrServerClosed 是优雅关闭的正常结果，不应被当作致命错误。
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("gateway server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down gateway...")
	// 用独立 context 控制关闭超时，避免无限期等待在途请求。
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
