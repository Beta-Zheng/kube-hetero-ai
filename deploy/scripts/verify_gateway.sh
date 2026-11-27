#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a
[ -f "${BASE_DIR}/config.env" ] && . "${BASE_DIR}/config.env"
set +a

export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.96.0.0/12,.cluster.local}"
HOST_VENV_DIR="${HOST_VENV_DIR:-${BASE_DIR}/.venv}"
KUBE_NAMESPACE="${KUBE_NAMESPACE:-kube-hetero-ai}"

C500_IP=$(kubectl get svc mock-c500 -n "${KUBE_NAMESPACE}" -o jsonpath='{.spec.clusterIP}')
A100_IP=$(kubectl get svc mock-a100 -n "${KUBE_NAMESPACE}" -o jsonpath='{.spec.clusterIP}')
PG_IP=$(kubectl get svc postgres -n "${KUBE_NAMESPACE}" -o jsonpath='{.spec.clusterIP}')
REDIS_IP=$(kubectl get svc redis -n "${KUBE_NAMESPACE}" -o jsonpath='{.spec.clusterIP}')
PROM_IP=$(kubectl get svc kube-prometheus-stack-prometheus -n monitoring -o jsonpath='{.spec.clusterIP}')

export GATEWAY_URL="${GATEWAY_URL:-http://127.0.0.1:30080}"
export MOCK_C500_URL="http://${C500_IP}:8000"
export MOCK_A100_URL="http://${A100_IP}:8000"

if [ -z "${PG_DSN:-}" ]; then
  PG_USER=$(kubectl get secret postgres-secret -n "${KUBE_NAMESPACE}" -o jsonpath='{.data.POSTGRES_USER}' 2>/dev/null | base64 -d || true)
  PG_PASS=$(kubectl get secret postgres-secret -n "${KUBE_NAMESPACE}" -o jsonpath='{.data.POSTGRES_PASSWORD}' 2>/dev/null | base64 -d || true)
  PG_DB=$(kubectl get secret postgres-secret -n "${KUBE_NAMESPACE}" -o jsonpath='{.data.POSTGRES_DB}' 2>/dev/null | base64 -d || true)
  if [ -z "${PG_USER}" ] || [ -z "${PG_PASS}" ] || [ -z "${PG_DB}" ]; then
    echo "ERROR: PG_DSN is not set in config.env/environment and failed to read credentials from secret/postgres-secret in namespace ${KUBE_NAMESPACE}." >&2
    exit 1
  fi
  PG_DSN="postgresql://${PG_USER}:${PG_PASS}@${PG_IP}:5432/${PG_DB}"
fi
export PG_DSN
export REDIS_HOST="${REDIS_HOST:-${REDIS_IP}}"
export PROM_URL="http://${PROM_IP}:9090"

echo "=== Running E2E verification against ${GATEWAY_URL} ==="
"${HOST_VENV_DIR}/bin/python" "${BASE_DIR}/benchmark/test_gateway_e2e.py"
