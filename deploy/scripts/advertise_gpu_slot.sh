#!/usr/bin/env bash
# Advertise the extended resource hetero.ai/elastic-gpu on the control-plane node.
#
# Kueue only tracks quota; kube-scheduler additionally needs a node that reports capacity for
# the resource before a pod requesting it can run. This is the documented way to advertise a
# node-level extended resource without a device plugin. Kubelet drops it on restart, so
# deploy_runtime_k8s.sh re-runs this script on every deploy.
set -euo pipefail

SLOT_RESOURCE="${SLOT_RESOURCE:-hetero.ai/elastic-gpu}"
SLOT_CAPACITY="${SLOT_CAPACITY:-2}"
NODE="${SLOT_NODE:-$(kubectl get node -l node-role.kubernetes.io/control-plane -o jsonpath='{.items[0].metadata.name}')}"
# JSON Pointer escapes "/" as "~1".
KEY="${SLOT_RESOURCE//\//~1}"

echo "=== Advertising ${SLOT_CAPACITY} x ${SLOT_RESOURCE} on node ${NODE}"
# RFC 6902 "add" replaces the member if it already exists, so one patch covers both cases.
kubectl patch node "${NODE}" --subresource=status --type=json -p="[
  {\"op\":\"add\",\"path\":\"/status/capacity/${KEY}\",\"value\":\"${SLOT_CAPACITY}\"},
  {\"op\":\"add\",\"path\":\"/status/allocatable/${KEY}\",\"value\":\"${SLOT_CAPACITY}\"}
]" >/dev/null

kubectl get node "${NODE}" -o json | python3 -c "
import json, sys
node = json.load(sys.stdin)
key = sys.argv[1]
cap = node['status']['capacity'].get(key, '0')
alloc = node['status']['allocatable'].get(key, '0')
print(f'capacity={cap} allocatable={alloc}')
sys.exit(0 if cap == sys.argv[2] and alloc == sys.argv[2] else 1)
" "${SLOT_RESOURCE}" "${SLOT_CAPACITY}"
