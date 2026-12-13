#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a
[ -f "${BASE_DIR}/config.env" ] && . "${BASE_DIR}/config.env"
set +a

export PATH="${HOME}/.local/go/bin:${HOME}/.local/bin:${PATH}"
unset HTTP_PROXY HTTPS_PROXY http_proxy https_proxy
export GOPROXY="${GOPROXY:-https://proxy.golang.org,direct}"
export GOSUMDB="${GOSUMDB:-sum.golang.google.cn}"
export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.96.0.0/12,.cluster.local}"

HOST_REPO_DIR="${HOST_REPO_DIR:-${BASE_DIR}}"
if (( $# > 1 )) || [[ $# == 1 && "$1" != --migrate ]]; then
    echo "usage: $0 [--migrate]" >&2
    exit 2
fi
bash "$BASE_DIR/deploy/scripts/check_gateway_schema.sh" "$@"
mkdir -p "${BASE_DIR}/bin"

echo "=== [1/4] Fetching Go modules & running unit tests ==="
cd "${BASE_DIR}/gateway"
go mod tidy
go test -v ./...

echo "=== [2/4] Building static Linux binary ==="
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "${BASE_DIR}/bin/gateway.new" ./cmd/gateway
chmod +x "${BASE_DIR}/bin/gateway.new"
mv -f "${BASE_DIR}/bin/gateway.new" "${BASE_DIR}/bin/gateway"

echo "=== [3/4] Restarting mock agents & applying gateway manifests ==="
kubectl rollout restart -n kube-hetero-ai deploy/mock-c500 deploy/mock-a100
sed -e "s|/opt/kube-hetero-ai|${HOST_REPO_DIR}|g" "${BASE_DIR}/deploy/k8s/04-gateway.yaml" | kubectl apply -f -
kubectl apply -f "${BASE_DIR}/deploy/observability/01-servicemonitor.yaml"
kubectl rollout restart -n kube-hetero-ai deploy/gateway

echo "=== [4/4] Waiting for rollouts ==="
kubectl rollout status -n kube-hetero-ai deploy/mock-c500 --timeout=3m
kubectl rollout status -n kube-hetero-ai deploy/mock-a100 --timeout=3m
kubectl rollout status -n kube-hetero-ai deploy/gateway --timeout=3m
kubectl get pods,svc -n kube-hetero-ai
