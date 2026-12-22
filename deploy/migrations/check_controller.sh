#!/usr/bin/env bash
# Never start two reconcilers using different leader election leases.
set -euo pipefail
ns=${1:?namespace required}
legacy=$(kubectl -n "$ns" get deployment slot-bridge-controller --ignore-not-found \
  -o jsonpath='{.spec.replicas}:{.status.replicas}')
if [[ -n "$legacy" && "$legacy" != "0:" && "$legacy" != "0:0" ]]; then
  echo "Legacy controller still active in $ns. Follow deploy/migrations/README.md before deploying." >&2
  exit 1
fi
