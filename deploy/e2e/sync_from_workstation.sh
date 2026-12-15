#!/usr/bin/env bash
# Push the committed tree of the current branch to the K8s host and (optionally) deploy it there.
#
# Run from the workstation (Git Bash / WSL / Linux):
#   KHA_HOST=user@host KHA_SSH_KEY=/path/to/id_ed25519_agent bash deploy/e2e/sync_from_workstation.sh [--deploy]
#
# Only tracked, committed files travel (git archive), so ignored artifacts (sim/, .venv, bin) stay
# where they are. The host copy is extracted over the existing tree and nothing is ever deleted
# there: files removed upstream stay on the host (prune by hand if one ever gets in the way).
# The host login shell is fish, so everything is executed through an explicit bash script.
set -euo pipefail

HOST="${KHA_HOST:?set KHA_HOST to user@host}"
KEY="${KHA_SSH_KEY:?set KHA_SSH_KEY to the private key path}"
REMOTE_DIR="${KHA_REMOTE_DIR:-\$HOME/kube-hetero-ai}"
SSH_OPTS=(-i "$KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15)

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TARBALL="$(mktemp -t kha-XXXXXX.tar)"
git -C "$ROOT" archive --format=tar -o "$TARBALL" HEAD
echo "archive: $(git -C "$ROOT" rev-parse --short HEAD) ($(stat -c %s "$TARBALL" 2>/dev/null || wc -c <"$TARBALL") bytes, branch $(git -C "$ROOT" branch --show-current))"

scp "${SSH_OPTS[@]}" "$TARBALL" "$HOST:/tmp/kha.tar"
ssh "${SSH_OPTS[@]}" "$HOST" "bash -c 'set -e; cd $REMOTE_DIR && tar -xf /tmp/kha.tar && echo synced to $REMOTE_DIR'"
# The tarball is left in the temp dir: this script deletes nothing, on either side.

if [ "${1:-}" = "--deploy" ]; then
  ssh "${SSH_OPTS[@]}" "$HOST" "bash $REMOTE_DIR/deploy/e2e/host_deploy.sh"
fi
