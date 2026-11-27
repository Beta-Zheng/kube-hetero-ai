#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a
[ -f "${BASE_DIR}/config.env" ] && . "${BASE_DIR}/config.env"
set +a

export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.96.0.0/12,.cluster.local}"
HOST_VENV_DIR="${HOST_VENV_DIR:-${BASE_DIR}/.venv}"

C500_IP=$(kubectl get svc mock-c500 -n kube-hetero-ai -o jsonpath='{.spec.clusterIP}')
A100_IP=$(kubectl get svc mock-a100 -n kube-hetero-ai -o jsonpath='{.spec.clusterIP}')
PG_IP=$(kubectl get svc postgres -n kube-hetero-ai -o jsonpath='{.spec.clusterIP}')
REDIS_IP=$(kubectl get svc redis -n kube-hetero-ai -o jsonpath='{.spec.clusterIP}')
PROM_IP=$(kubectl get svc kube-prometheus-stack-prometheus -n monitoring -o jsonpath='{.spec.clusterIP}')

export GATEWAY_URL="${GATEWAY_URL:-http://127.0.0.1:30080}"
export MOCK_C500_URL="http://${C500_IP}:8000"
export MOCK_A100_URL="http://${A100_IP}:8000"
export PG_DSN="${PG_DSN:-postgresql://hetero:hetero_finops_2026@${PG_IP}:5432/hetero_ai}"
export REDIS_HOST="${REDIS_HOST:-${REDIS_IP}}"
export PROM_URL="http://${PROM_IP}:9090"

echo "=== Running E2E verification against ${GATEWAY_URL} ==="
"${HOST_VENV_DIR}/bin/python" "${BASE_DIR}/benchmark/test_gateway_e2e.py"
