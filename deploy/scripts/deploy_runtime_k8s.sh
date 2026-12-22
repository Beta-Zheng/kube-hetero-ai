#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a
[ -f "${BASE_DIR}/config.env" ] && . "${BASE_DIR}/config.env"
set +a

[ -n "${HTTP_PROXY:-}" ] && export HTTP_PROXY || unset HTTP_PROXY http_proxy
[ -n "${HTTPS_PROXY:-}" ] && export HTTPS_PROXY || unset HTTPS_PROXY https_proxy
export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.96.0.0/12,.cluster.local}"

HOST_REPO_DIR="${HOST_REPO_DIR:-${BASE_DIR}}"
HOST_VENV_DIR="${HOST_VENV_DIR:-${BASE_DIR}/.venv}"
KUBE_NAMESPACE="${KUBE_NAMESPACE:-kube-hetero-ai}"

bash "${BASE_DIR}/deploy/migrations/check_controller.sh" kube-hetero-ai

echo "=== [1/6] Applying namespace, PostgreSQL Secret, Redis, and PostgreSQL ==="
kubectl apply -f "${BASE_DIR}/deploy/k8s/00-namespace.yaml"

if [ -n "${POSTGRES_PASSWORD:-}" ]; then
  kubectl create secret generic postgres-secret -n "${KUBE_NAMESPACE}" \
    --from-literal=POSTGRES_DB="${POSTGRES_DB:-hetero_ai}" \
    --from-literal=POSTGRES_USER="${POSTGRES_USER:-hetero}" \
    --from-literal=POSTGRES_PASSWORD="${POSTGRES_PASSWORD}" \
    --dry-run=client -o yaml | kubectl apply -f -
elif ! kubectl get secret postgres-secret -n "${KUBE_NAMESPACE}" >/dev/null 2>&1; then
  echo "ERROR: POSTGRES_PASSWORD is not set in config.env and secret/postgres-secret does not exist in namespace ${KUBE_NAMESPACE}." >&2
  exit 1
fi

kubectl apply -f "${BASE_DIR}/deploy/k8s/01-redis.yaml"
kubectl apply -f "${BASE_DIR}/deploy/k8s/02-postgres.yaml"

echo "=== [2/6] Installing Kueue v0.10.4 into kube-hetero-ai ==="
helm upgrade --install kueue oci://registry.k8s.io/kueue/charts/kueue \
  --version 0.10.4 \
  --namespace kube-hetero-ai \
  --wait --timeout 5m

echo "=== [3/6] Installing KEDA v2.16.1 into kube-hetero-ai ==="
helm repo add kedacore https://kedacore.github.io/charts --force-update
helm repo update kedacore
helm upgrade --install keda kedacore/keda \
  --version 2.16.1 \
  --namespace kube-hetero-ai \
  --wait --timeout 5m

echo "=== [4/6] Checking Prometheus ServiceMonitor selector ==="
SM_SEL=$(kubectl get prometheus -n monitoring -o jsonpath='{.items[0].spec.serviceMonitorSelector}' || true)
SM_NS_SEL=$(kubectl get prometheus -n monitoring -o jsonpath='{.items[0].spec.serviceMonitorNamespaceSelector}' || true)
echo "Prometheus serviceMonitorSelector: ${SM_SEL}"
echo "Prometheus serviceMonitorNamespaceSelector: ${SM_NS_SEL}"

echo "=== [5/6] Applying Kueue queues, GPUAllocation CRD, Mock GPU Agents, and ServiceMonitor ==="
kubectl apply -f "${BASE_DIR}/deploy/kueue/01-queues.yaml"
# The generated CRD is the source of truth; deploy/crd/ keeps an identical copy for reference.
kubectl apply -f "${BASE_DIR}/controller/config/crd/bases/hetero.ai_gpuallocations.yaml"
# Kueue tracks quota for hetero.ai/elastic-gpu; kube-scheduler also needs the node to report it.
bash "${BASE_DIR}/deploy/scripts/advertise_gpu_resource.sh"
sed -e "s|/opt/kube-hetero-ai/.venv|${HOST_VENV_DIR}|g" -e "s|/opt/kube-hetero-ai|${HOST_REPO_DIR}|g" \
  "${BASE_DIR}/deploy/k8s/03-mock-agents.yaml" | kubectl apply -f -
kubectl apply -f "${BASE_DIR}/deploy/observability/01-servicemonitor.yaml"

echo "=== [6/6] Waiting for workloads to become ready ==="
kubectl rollout status -n kube-hetero-ai deploy/redis --timeout=3m
kubectl rollout status -n kube-hetero-ai deploy/postgres --timeout=3m
kubectl rollout status -n kube-hetero-ai deploy/mock-c500 --timeout=3m
kubectl rollout status -n kube-hetero-ai deploy/mock-c500-elastic-1 --timeout=3m
kubectl rollout status -n kube-hetero-ai deploy/mock-a100 --timeout=3m
kubectl get pods,pvc,svc -n kube-hetero-ai
