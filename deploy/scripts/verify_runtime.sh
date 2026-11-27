#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a
[ -f "${BASE_DIR}/config.env" ] && . "${BASE_DIR}/config.env"
set +a

export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.96.0.0/12,.cluster.local}"
HOST_VENV_DIR="${HOST_VENV_DIR:-${BASE_DIR}/.venv}"
GO_BIN="${GO_BIN:-$(command -v go || echo "${HOME}/.local/go/bin/go")}"

echo "=== [1/6] Pods, PVCs, Services in kube-hetero-ai ==="
kubectl get pods,pvc,svc -n kube-hetero-ai -o wide

echo "=== [2/6] Redis PING & Lua test ==="
kubectl exec -n kube-hetero-ai deploy/redis -- redis-cli ping
kubectl exec -n kube-hetero-ai deploy/redis -- redis-cli EVAL "return redis.call('PING')" 0

echo "=== [3/6] PostgreSQL schema & seed data ==="
kubectl exec -n kube-hetero-ai deploy/postgres -- psql -U hetero -d hetero_ai -c "SELECT gpu_model, vendor, vram_gb, hourly_price_usd FROM gpu_pricing ORDER BY gpu_model;"
kubectl exec -n kube-hetero-ai deploy/postgres -- psql -U hetero -d hetero_ai -c "SELECT tenant_id, rpm_limit, tpm_limit, balance_tokens FROM tenant_quotas ORDER BY tenant_id;"

echo "=== [4/6] Kueue Queues, Smoke Job, and KEDA APIService ==="
kubectl get clusterqueue hetero-cluster-queue -o wide
kubectl get localqueue -n kube-hetero-ai -o wide
kubectl get apiservices v1beta1.external.metrics.k8s.io

kubectl delete job kueue-smoke-job -n kube-hetero-ai --ignore-not-found
cat <<'EOF' | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: kueue-smoke-job
  namespace: kube-hetero-ai
  labels:
    kueue.x-k8s.io/queue-name: hetero-local-queue
spec:
  backoffLimit: 1
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: smoke
          image: redis:7.4-alpine
          imagePullPolicy: IfNotPresent
          command: ["sh", "-c", "echo kueue-smoke-ok"]
          resources:
            requests:
              cpu: 50m
              memory: 64Mi
EOF

kubectl wait --for=condition=complete job/kueue-smoke-job -n kube-hetero-ai --timeout=60s
kubectl get workloads.kueue.x-k8s.io -n kube-hetero-ai
kubectl delete job kueue-smoke-job -n kube-hetero-ai --ignore-not-found

echo "=== [5/6] Mock GPU Agents SSE + Metrics + Prometheus Scrape ==="
kubectl exec -n kube-hetero-ai deploy/mock-c500 -- python -c '
import os, time, json, httpx
for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
    os.environ.pop(k, None)

with httpx.Client(timeout=15.0) as client:
    r_health = client.get("http://127.0.0.1:8000/health")
    r_health.raise_for_status()
    print("mock-c500 /health:", r_health.json())

    payload = {
        "model": "Qwen3.5-9B",
        "messages": [{"role": "user", "content": "Hello KubeHetero-AI"}],
        "max_tokens": 8,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    chunks = []
    with client.stream("POST", "http://127.0.0.1:8000/v1/chat/completions", json=payload) as resp:
        resp.raise_for_status()
        for line in resp.iter_lines():
            if line:
                chunks.append(line)
    print("SSE chunk count:", len(chunks))
    print("SSE tail:", chunks[-3:])

    prom_url = "http://kube-prometheus-stack-prometheus.monitoring.svc.cluster.local:9090/api/v1/query"
    found = []
    for _ in range(12):
        pr = client.get(prom_url, params={"query": "hetero_gpu_mem_total_bytes"})
        pr.raise_for_status()
        res = pr.json().get("data", {}).get("result", [])
        nodes = sorted({item["metric"].get("node_id") for item in res})
        if "moark-c500-mock" in nodes and "colab-a100-mock" in nodes:
            found = res
            break
        time.sleep(3)
    print("Prometheus scraped series count:", len(found))
    for item in found:
        print(" ", item["metric"].get("node_id"), item["metric"].get("gpu_model"), item["value"])
    assert len(found) >= 2, "Expected both mock-c500 and mock-a100 metrics in Prometheus"
'

echo "=== [6/6] Host Toolchains ==="
"${GO_BIN}" version
"${HOST_VENV_DIR}/bin/python" --version
echo "ALL_RUNTIME_CHECKS_PASSED"
