// Package main 是 Slot-Bridge Controller 的可执行入口。
//
// 进程以固定周期轮询 KEDA 在线租约 Deployment 的副本数，据此在「在线高峰扩容」与
// 「低谷缩容恢复」两种状态间切换：挂起/恢复 Kueue 离线 Job、切换 Slot-1 Agent 的槽位模式、
// 向 Go AI 网关注册 Slot-1 节点；同时对外提供 /healthz 健康检查与 /metrics 指标端点。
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

// getEnv 读取环境变量；当变量未设置或为空字符串时返回 fallback 默认值。
// 全部可配置项集中经由它读取，便于在集群中只用环境变量覆盖默认行为。
func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// main 装载配置、初始化依赖、启动后台调谐循环与 HTTP 服务，
// 并在收到 SIGINT/SIGTERM 时优雅停机。
func main() {
	pollMs, _ := strconv.Atoi(getEnv("POLL_INTERVAL_MS", "2000"))
	// 设置轮询下限，避免配置过小时高频访问 Kubernetes API；解析失败时 Atoi 返回 0，
	// 同样会被钳到该下限。
	if pollMs < 500 {
		pollMs = 500
	}

	// 控制器配置全部来自环境变量，默认值对应 kube-hetero-ai 命名空间下的典型部署。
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

	// 控制器运行在集群内，依赖 Pod 的 ServiceAccount 访问 Kubernetes API；初始化失败则直接退出。
	kubeClient, err := bridge.NewInClusterKubeClient()
	if err != nil {
		log.Fatalf("in-cluster k8s client init failed: %v", err)
	}
	// Agent 与 Gateway 的控制调用共用一个带超时的 HTTP 客户端。
	httpClient := bridge.NewHTTPClient()
	ctrl := bridge.NewController(cfg, kubeClient, httpClient, httpClient)

	// 将 SIGINT/SIGTERM 转换为 ctx 取消信号，供调谐循环和 HTTP 服务共用，实现统一停机。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 后台调谐循环：先立即执行一次，再按 PollInterval 周期执行。
	// 单次调谐失败只记录日志而不退出，依靠下一轮重试达成最终一致（best-effort 语义）；
	// 每轮结束都检查 ctx.Done()，确保停机信号能及时中断循环。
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
	// /healthz 仅表示进程存活，不探测 Kubernetes 或下游 Agent/Gateway 的可用性。
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	// /metrics 输出 Prometheus 文本格式的槽位桥接指标。
	mux.HandleFunc("/metrics", ctrl.MetricsHandler)

	// ReadHeaderTimeout 限制读取请求头的等待时间，避免慢连接（Slowloris）长期占用连接。
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	// 服务在独立 goroutine 运行中；ErrServerClosed 是 Shutdown 触发的正常退出，不视为错误。
	go func() {
		log.Printf("Slot-Bridge Controller listening on %s (lease=%s/%s)", cfg.ListenAddr, cfg.Namespace, cfg.LeaseDeployment)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	// 阻塞等待停机信号，再给在途 HTTP 请求最多 5 秒的宽限期完成。
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
