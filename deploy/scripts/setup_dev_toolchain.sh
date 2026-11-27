#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a
[ -f "${BASE_DIR}/config.env" ] && . "${BASE_DIR}/config.env"
set +a

[ -n "${HTTP_PROXY:-}" ] && export HTTP_PROXY || unset HTTP_PROXY http_proxy
[ -n "${HTTPS_PROXY:-}" ] && export HTTPS_PROXY || unset HTTPS_PROXY https_proxy
export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,10.96.0.0/12,.cluster.local}"
export GOPROXY="${GOPROXY:-https://proxy.golang.org,direct}"

GO_VERSION="1.23.6"
GO_INSTALL_DIR="${HOME}/.local/go"
LOCAL_BIN="${HOME}/.local/bin"
VENV_DIR="${HOST_VENV_DIR:-${BASE_DIR}/.venv}"
REPO_DIR="${HOST_REPO_DIR:-${BASE_DIR}}"

mkdir -p "${HOME}/.local" "${LOCAL_BIN}" "${HOME}/.venvs"

echo "=== [1/4] Checking Go ${GO_VERSION} ==="
if [[ -x "${GO_INSTALL_DIR}/bin/go" ]] && "${GO_INSTALL_DIR}/bin/go" version | grep -q "go${GO_VERSION}"; then
  echo "Go ${GO_VERSION} already installed at ${GO_INSTALL_DIR}"
else
  TMP_GO="/tmp/go${GO_VERSION}.linux-amd64.tar.gz"
  curl -fsSL "https://dl.google.com/go/go${GO_VERSION}.linux-amd64.tar.gz" -o "${TMP_GO}"
  rm -rf "${GO_INSTALL_DIR}"
  tar -C "${HOME}/.local" -xzf "${TMP_GO}"
  rm -f "${TMP_GO}"
fi

if ! grep -q "kube-hetero-ai go env" "${HOME}/.bashrc" 2>/dev/null; then
  cat >> "${HOME}/.bashrc" <<'EOF'

# kube-hetero-ai go env
export PATH="$HOME/.local/go/bin:$HOME/.local/bin:$PATH"
export GOPROXY="https://goproxy.cn,direct"
EOF
fi

mkdir -p "${HOME}/.config/fish"
if ! grep -q "kube-hetero-ai go env" "${HOME}/.config/fish/config.fish" 2>/dev/null; then
  cat >> "${HOME}/.config/fish/config.fish" <<'EOF'

# kube-hetero-ai go env
fish_add_path $HOME/.local/go/bin $HOME/.local/bin
set -gx GOPROXY https://goproxy.cn,direct
EOF
fi

echo "=== [2/4] Checking uv ==="
if [[ ! -x "${LOCAL_BIN}/uv" ]]; then
  curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR="${LOCAL_BIN}" UV_NO_MODIFY_PATH=1 sh
fi

echo "=== [3/4] Provisioning Python 3.10 venv at ${VENV_DIR} ==="
if [[ ! -d "${VENV_DIR}" ]]; then
  "${LOCAL_BIN}/uv" venv --python /usr/bin/python3 "${VENV_DIR}"
fi

"${LOCAL_BIN}/uv" pip install --python "${VENV_DIR}/bin/python" \
  -r "${REPO_DIR}/agent/requirements.txt" \
  redis "psycopg[binary]" simpy

echo "=== [4/4] Toolchain versions ==="
"${GO_INSTALL_DIR}/bin/go" version
"${LOCAL_BIN}/uv" --version
"${VENV_DIR}/bin/python" --version
