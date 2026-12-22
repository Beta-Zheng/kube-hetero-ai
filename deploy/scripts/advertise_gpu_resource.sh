#!/usr/bin/env bash
# Advertise the extended resource hetero.ai/elastic-gpu on the control-plane node.
#
# Kueue only tracks quota; kube-scheduler additionally needs a node that reports capacity for
# the resource before a pod requesting it can run. This is the documented way to advertise a
# node-level extended resource without a device plugin. Kubelet drops it on restart, so
# deploy_runtime_k8s.sh re-runs this script on every deploy.
set -euo pipefail

GPU_RESOURCE="${GPU_RESOURCE:-hetero.ai/elastic-gpu}"
GPU_CAPACITY="${GPU_CAPACITY:-2}"
NODE="${GPU_NODE:-$(kubectl get node -l node-role.kubernetes.io/control-plane -o jsonpath='{.items[0].metadata.name}')}"
# JSON Pointer escapes "/" as "~1".
KEY="${GPU_RESOURCE//\//~1}"

echo "=== Advertising ${GPU_CAPACITY} x ${GPU_RESOURCE} on node ${NODE}"
# RFC 6902 "add" replaces the member if it already exists, so one patch covers both cases.
kubectl patch node "${NODE}" --subresource=status --type=json -p="[
  {\"op\":\"add\",\"path\":\"/status/capacity/${KEY}\",\"value\":\"${GPU_CAPACITY}\"},
  {\"op\":\"add\",\"path\":\"/status/allocatable/${KEY}\",\"value\":\"${GPU_CAPACITY}\"}
]" >/dev/null

kubectl get node "${NODE}" -o json | python3 -c "
import json, sys
node = json.load(sys.stdin)
key = sys.argv[1]
cap = node['status']['capacity'].get(key, '0')
alloc = node['status']['allocatable'].get(key, '0')
print(f'capacity={cap} allocatable={alloc}')
sys.exit(0 if cap == sys.argv[2] and alloc == sys.argv[2] else 1)
" "${GPU_RESOURCE}" "${GPU_CAPACITY}"
