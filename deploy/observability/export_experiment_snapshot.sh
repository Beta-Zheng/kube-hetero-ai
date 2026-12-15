#!/usr/bin/env bash
# Export Prometheus metrics, Loki logs, and Kubernetes state for an experiment window.
# Usage: export_experiment_snapshot.sh <exp_name> [duration_minutes]
# Example: export_experiment_snapshot.sh e4_spot_failover 15

set -euo pipefail

EXP_NAME="${1:?Usage: $0 <exp_name> [duration_minutes]}"
DURATION_MIN="${2:-15}"
KUBECONFIG_PATH="${KUBECONFIG:-/etc/kubernetes/admin.conf}"
SNAPSHOT_DIR="${SNAPSHOT_DIR:-/mnt/k8s-data/experiments}"
DATA_MOUNT="${DATA_MOUNT:-/mnt/k8s-data}"

TS="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_DIR="${SNAPSHOT_DIR}/${EXP_NAME}_${TS}"
mkdir -p "${OUT_DIR}/metrics" "${OUT_DIR}/logs"

END_SEC="$(date -u +%s)"
START_SEC="$((END_SEC - DURATION_MIN * 60))"
START_NS="${START_SEC}000000000"
END_NS="${END_SEC}000000000"

PROM_SVC="$(kubectl --kubeconfig="${KUBECONFIG_PATH}" -n monitoring get svc prometheus-server -o jsonpath='{.spec.clusterIP}')"
LOKI_SVC="$(kubectl --kubeconfig="${KUBECONFIG_PATH}" -n monitoring get svc loki -o jsonpath='{.spec.clusterIP}')"

PROM_URL="http://${PROM_SVC}:80"
LOKI_URL="http://${LOKI_SVC}:3100"

cat > "${OUT_DIR}/meta.json" <<EOF
{
  "experiment": "${EXP_NAME}",
  "exported_at_utc": "${TS}",
  "window_minutes": ${DURATION_MIN},
  "start_unix": ${START_SEC},
  "end_unix": ${END_SEC}
}
EOF

query_prom_range() {
  local name="$1"
  local expr="$2"
  curl -sfG "${PROM_URL}/api/v1/query_range" \
    --data-urlencode "query=${expr}" \
    --data-urlencode "start=${START_SEC}" \
    --data-urlencode "end=${END_SEC}" \
    --data-urlencode "step=5s" \
    -o "${OUT_DIR}/metrics/${name}.json" || echo "WARN: prom query failed: ${name}" >&2
}

echo "[1/3] Exporting Prometheus range metrics (${DURATION_MIN}m, 5s step)..."
query_prom_range "gpu_util_ratio" 'hetero_gpu_util_ratio'
query_prom_range "gpu_mem_used_bytes" 'hetero_gpu_mem_used_bytes'
query_prom_range "kv_cache_usage_ratio" 'hetero_node_kv_cache_usage_ratio'
query_prom_range "vllm_requests_waiting" 'vllm:num_requests_waiting'
query_prom_range "gateway_ttft_p50_ms" 'histogram_quantile(0.50, sum(rate(hetero_gateway_ttft_seconds_bucket[1m])) by (le, node_id)) * 1000'
query_prom_range "gateway_ttft_p99_ms" 'histogram_quantile(0.99, sum(rate(hetero_gateway_ttft_seconds_bucket[1m])) by (le, node_id)) * 1000'
query_prom_range "gateway_requests_rate" 'sum by (node_id, status, disconnected) (rate(hetero_gateway_requests_total[1m]))'
query_prom_range "gateway_tokens_rate" 'sum by (tenant_id, gpu_model, type) (rate(hetero_gateway_tokens_total[1m]))'
query_prom_range "gateway_backend_healthy" 'hetero_gateway_backend_healthy'
query_prom_range "gateway_backend_inflight" 'hetero_gateway_backend_local_inflight'
query_prom_range "gateway_ledger_pending" 'hetero_gateway_ledger_pending'
query_prom_range "host_cpu_pct" '100 - (avg(rate(node_cpu_seconds_total{mode="idle"}[1m])) * 100)'
query_prom_range "host_mem_pct" '(1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)) * 100'

echo "[2/3] Exporting Loki logs for kube-hetero-ai..."
curl -sfG "${LOKI_URL}/loki/api/v1/query_range" \
  --data-urlencode 'query={namespace="kube-hetero-ai"}' \
  --data-urlencode "start=${START_NS}" \
  --data-urlencode "end=${END_NS}" \
  --data-urlencode "limit=5000" \
  -o "${OUT_DIR}/logs/kube-hetero-ai-loki.json" || echo "WARN: loki export failed" >&2

echo "[3/3] Exporting Kubernetes cluster snapshot..."
kubectl --kubeconfig="${KUBECONFIG_PATH}" -n kube-hetero-ai get pods,svc,jobs -o wide > "${OUT_DIR}/k8s_resources.txt"
kubectl --kubeconfig="${KUBECONFIG_PATH}" -n kube-hetero-ai get events --sort-by='.lastTimestamp' > "${OUT_DIR}/k8s_events.txt"
df -h / "${DATA_MOUNT}" > "${OUT_DIR}/host_disk.txt" 2>/dev/null || df -h / > "${OUT_DIR}/host_disk.txt"

echo "Snapshot saved to: ${OUT_DIR}"
