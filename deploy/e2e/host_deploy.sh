#!/usr/bin/env bash
# Incremental deploy of the working copy to the K8s host.
#
# Run on the host (bash, not the login shell):  bash ~/kube-hetero-ai/deploy/e2e/host_deploy.sh
# after the tree was synced (see sync_from_workstation.sh). The host copy is a plain file tree,
# not a git checkout. Does: unit tests -> static builds -> apply manifests -> roll the pods that
# run hostPath binaries/code -> wait.
#
# Skips helm installs, CRD/namespace/secret creation is idempotent via kubectl apply.
# Env: SKIP_TESTS=1 skips go test (deploy only), RESTART=0 skips pod restarts.
set -euo pipefail

export PATH="$HOME/.local/go/bin:$HOME/.local/bin:$PATH"
unset HTTP_PROXY HTTPS_PROXY http_proxy https_proxy || true
export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"
export GOSUMDB="${GOSUMDB:-sum.golang.google.cn}"
export NO_PROXY="localhost,127.0.0.1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.96.0.0/12,.cluster.local"
export GOFLAGS="-mod=mod"

REPO="$HOME/kube-hetero-ai"
NS=kube-hetero-ai
cd "$REPO"
bash deploy/migrations/check_controller.sh "$NS"
bash deploy/scripts/check_gateway_schema.sh
manifest() { sed -e "s|/opt/kube-hetero-ai|$REPO|g" "$1"; }

echo "=== [1/5] Unit tests + static builds (gateway, controller)"
mkdir -p bin
if [ "${SKIP_TESTS:-0}" != "1" ]; then
  ( cd gateway && go vet ./... && go test ./... -count=1 -timeout 120s )
  ( cd controller && go vet ./... && go test ./... -count=1 -timeout 120s )
fi
( cd gateway && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$REPO/bin/gateway" ./cmd/gateway )
( cd controller && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$REPO/bin/controller" ./cmd/controller )
ls -la bin/gateway bin/controller | awk '{print $5, $9}'

echo "=== [2/5] Python venv for the mock agents"
if [ ! -x .venv/bin/python ]; then uv venv .venv --python 3.10; fi
uv pip install --python .venv/bin/python -r agent/requirements.txt 2>&1 | tail -1
.venv/bin/python -c "import fastapi, uvicorn, httpx; print('venv ok')"

# Two copies of the CRD exist (generated one and the deploy one). If they disagree the API server
# silently prunes every status field that is only in the generated one, and the controller looks
# like it stores nothing. Observed once; make it impossible to miss again.
if ! cmp -s controller/config/crd/bases/hetero.ai_gpuallocations.yaml deploy/crd/hetero.ai_gpuallocations.yaml; then
  echo "CRD copies differ: controller/config/crd/bases/hetero.ai_gpuallocations.yaml vs deploy/crd/" >&2
  diff controller/config/crd/bases/hetero.ai_gpuallocations.yaml deploy/crd/hetero.ai_gpuallocations.yaml | head -20 >&2
  exit 1
fi

echo "=== [3/5] Apply manifests"
manifest deploy/k8s/03-mock-agents.yaml | kubectl apply -f -
manifest deploy/k8s/04-gateway.yaml | kubectl apply -f -
kubectl apply -f deploy/crd/hetero.ai_gpuallocations.yaml
kubectl apply -f deploy/kueue/01-queues.yaml
kubectl apply -f deploy/keda/01-scaledobject.yaml
bash deploy/scripts/advertise_gpu_resource.sh
manifest deploy/k8s/05-controller.yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/06-gpuallocation.yaml

echo "=== [4/5] Roll pods that mount hostPath code/binaries"
if [ "${RESTART:-1}" = "1" ]; then
  kubectl -n "$NS" rollout restart deploy/gateway deploy/gpu-allocation-controller deploy/mock-c500 deploy/mock-a100 deploy/mock-c500-elastic-1
fi

echo "=== [5/5] Wait"
for d in mock-c500 mock-c500-elastic-1 mock-a100 gateway gpu-allocation-controller; do
  kubectl -n "$NS" rollout status "deploy/$d" --timeout=240s
done
kubectl -n "$NS" get pods -o wide | cut -c1-130
