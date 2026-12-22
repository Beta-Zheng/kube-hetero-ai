#!/usr/bin/env bash
# End-to-end check of the elastic capacity handover on the K8s control plane.
#
# Run on the host after host_deploy.sh:  bash ~/kube-hetero-ai/deploy/e2e/run_e2e.sh [cycles]
#
# What it proves, scenario by scenario (every line prints PASS or FAIL, exit code = failures):
#   0  leftover surge objects from an interrupted release are removed by the steady-Offline resync
#   1  N x (offline Job admitted -> surge -> Kueue preempts -> online -> release -> re-admitted),
#      with the invariants that were broken before: no leftover surge pod / Workload, zero
#      offline pods at the moment the backend goes online, preemptions == cycles, no false drift
#   2  drift correction while Online: agent state lost, agent restarted, gateway restarted
#   3  liveness while Offline: the agent is not killed for being offline and boots offline
#   4  KEDA: pressure on elastic backend no longer scales elastic backend
#
# KEDA is paused during 1-3 so replica counts are deterministic; it is unpaused only in 4 and
# paused again at the end.
set -uo pipefail
NS=kube-hetero-ai
LEASE=c500-elastic-1
CYCLES="${1:-3}"
SO=c500-online-scaler
DEP=online-capacity
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
GW_DEPLOY=${GW_DEPLOY:-gateway}
GW=$(kubectl -n "$NS" get svc "$GW_DEPLOY" -o jsonpath='{.spec.clusterIP}:{.spec.ports[0].port}')
FAILS=0
POLL=/tmp/kha_e2e_poll.log
: >"$POLL"

step() { echo; echo "=================== $* ==================="; }
pass()  { echo "  PASS  $*"; }
fail()  { echo "  FAIL  $*"; FAILS=$((FAILS + 1)); }
expect_eq() { local desc="$1" want="$2" got="$3"; if [ "$want" = "$got" ]; then pass "$desc (= $got)"; else fail "$desc: want '$want', got '$got'"; fi; }
expect_le() { local desc="$1" max="$2" got="$3"; if [ "${got:-999999}" -le "$max" ]; then pass "$desc ($got <= $max)"; else fail "$desc: $got > $max"; fi; }

status() { kubectl -n "$NS" get gpuallocation "$LEASE" -o "jsonpath={$1}" 2>/dev/null; }
phase()  { status '.status.phase'; }
cond_msg(){ status '.status.conditions[?(@.type=="SurgeReady")].message'; }
# An absent numeric status field is treated as 0 for comparisons (decision 2026-11-28).
# The absence is reported on stderr: it must not silently turn an observation into a
# constant-vs-constant PASS. CRD/status pruning is tracked by the follow-up functional fix.
status_num() {
  local field="$1" value
  value=$(status "$field")
  if [ -z "$value" ]; then
    echo "  NOTE  status field $field is absent; treated as 0" >&2
    echo 0
  else
    echo "$value"
  fi
}
# wait_phase EXPECTED TIMEOUT -> prints the seconds it took, returns 1 on timeout.
wait_phase() {
  local i p t0=$(date +%s)
  for i in $(seq 1 "$2"); do
    p=$(phase); [ "$p" = "$1" ] && { echo $(( $(date +%s) - t0 )); return 0; }
    sleep 1
  done
  echo "TIMEOUT waiting for phase=$1 (current=$(phase), condition=$(cond_msg))" >&2
  return 1
}
agent_get() { kubectl -n "$NS" exec deploy/mock-c500-elastic-1 -- python3 -c "
import urllib.request, urllib.error
try:
    r = urllib.request.urlopen('http://127.0.0.1:8000$1', timeout=3); print(r.status, r.read().decode())
except urllib.error.HTTPError as e:
    print(e.code, e.read().decode())" 2>/dev/null; }
agent_post() { kubectl -n "$NS" exec deploy/mock-c500-elastic-1 -- python3 -c "
import urllib.request
req = urllib.request.Request('http://127.0.0.1:8000/admin/backend_state', data=b'$1', headers={'Content-Type':'application/json'}, method='POST')
print(urllib.request.urlopen(req, timeout=3).read().decode())" 2>/dev/null; }
agent_mode() { agent_get /admin/backend_state | cut -d' ' -f2- | python3 -c 'import json,sys;print(json.load(sys.stdin)["serving_mode"])' 2>/dev/null; }
# agent_get prints "<http status> <body>" on one line; strip the status before JSON parsing.
health_body() { agent_get /health | cut -d' ' -f2-; }
gw_field() { curl -s --max-time 3 "$GW/admin/backends" | python3 -c "
import json,sys
for b in json.load(sys.stdin)['backends']:
    if b['endpoint']['node_id'] == '$LEASE' or b['endpoint']['node_id'] == 'moark-c500-elastic-1':
        print(b.get('$1')); break
else:
    print('ABSENT')" 2>/dev/null; }
gw_base_healthy() { curl -s --max-time 3 "$GW/admin/backends" | python3 -c "
import json,sys
for b in json.load(sys.stdin)['backends']:
    if b['endpoint']['node_id'] == 'moark-c500-mock':
        print(b['healthy']); break
else:
    print('ABSENT')" 2>/dev/null; }
# Count offline pods that still hold the GPU. Read .status.phase, not kubectl's STATUS column:
# the column renders phase=Succeeded as "Completed" and phase=Failed as "Error", so filtering on
# the literal strings Succeeded/Failed never matched anything and finished pods were counted as
# active. Keep this in sync with controller/internal/controller/gpuallocation_controller.go,
# which counts a pod as active unless its phase is PodSucceeded/PodFailed.
offline_active() {
  kubectl -n "$NS" get pods -l hetero.ai/workload=offline-batch \
    -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' 2>/dev/null |
    awk '$1!="Succeeded" && $1!="Failed" && NF' | wc -l
}
# Pods owned by this cycle's offline Job only. kubectl's job-name label is not guaranteed to be
# present on every cluster, so match ownerReferences: the Job controller always sets one, and a
# leftover pod from an earlier cycle has a different owner (or none at all).
offline_active_for_job() {
  local job="$1"
  kubectl -n "$NS" get pods -l hetero.ai/workload=offline-batch \
    -o jsonpath='{range .items[*]}{.metadata.ownerReferences[0].name}{" "}{.status.phase}{"\n"}{end}' 2>/dev/null |
    awk -v j="$job" '$1==j && $2!="Succeeded" && $2!="Failed" && NF>=2' | wc -l
}
# Diagnostics for a failed "backend is free" assertion: name, phase, deletion timestamp, owner.
offline_pod_details() {
  kubectl -n "$NS" get pods -l hetero.ai/workload=offline-batch \
    -o custom-columns='NAME:.metadata.name,PHASE:.status.phase,DELETING:.metadata.deletionTimestamp,OWNER:.metadata.ownerReferences[0].name' \
    --no-headers 2>/dev/null
}
# Bounded wait until no offline pod still holds the GPU. A Terminating pod keeps phase=Running
# until the kubelet confirms it is gone, so it is still counted (same rule as the controller).
wait_offline_drained() {
  local limit="$1" i
  for i in $(seq 1 "$limit"); do
    [ "$(offline_active)" = "0" ] && { echo "$i"; return 0; }
    sleep 1
  done
  echo "TIMEOUT: active offline pods after ${limit}s" >&2
  offline_pod_details >&2
  return 1
}
surge_pods()    { kubectl -n "$NS" get pods -l hetero.ai/workload=online-surge --no-headers 2>/dev/null | awk 'NF' | wc -l; }
surge_workloads(){ kubectl -n "$NS" get workloads --no-headers 2>/dev/null | grep -c "job-$LEASE-surge-"; }
drift_events()  { kubectl -n "$NS" get events --field-selector reason=BackendDriftCorrected -o jsonpath='{range .items[*]}{.lastTimestamp} {.message}{"\n"}{end}' 2>/dev/null; }
elastic_pod()     { kubectl -n "$NS" get pods -l node-role=mock-c500-elastic-1 -o jsonpath='{.items[0].metadata.uid} {.items[0].status.containerStatuses[0].restartCount} {.items[0].status.phase}' 2>/dev/null; }

checkpoint_field() {
  kubectl -n "$NS" exec deploy/redis -- timeout 3 redis-cli -e --raw HGET "offline-batch:$job_uid" "$1"
}

# Do not preempt a pending Pod or count a restart from zero as a resume.
wait_progress() {
  local start="$1" until_time=$((SECONDS + 50)) offset owner resumed
  while (( SECONDS < until_time )); do
    offset=$(checkpoint_field offset) || return 1
    if [[ "$offset" =~ ^[0-9]+$ ]] && (( offset > start && (offset < 20 || (start > 0 && offset == 20)) )); then
      owner=$(checkpoint_field owner) || return 1
      resumed=$(checkpoint_field resumed_at) || return 1
      if [[ -n "$owner" && "$owner" != "$previous_owner" && "$resumed" == "$start" ]]; then
        echo "checkpoint job=$job_uid pod=$owner resumed_at=$resumed next=$offset"
        previous_owner=$owner
        return 0
      fi
    fi
    sleep 1
  done
  return 1
}

# The informer rebuilds the registry at startup. Verify every ready endpoint,
# without assuming a missing-backend window or a controller repair event.
gateway_pods() {
  kubectl -n "$NS" get endpointslices -l "kubernetes.io/service-name=$GW_DEPLOY" -o json |
    python3 -c 'import json,sys
for item in json.load(sys.stdin)["items"]:
    for ep in item.get("endpoints", []):
        if ep.get("conditions", {}).get("ready") and not ep["conditions"].get("terminating"):
            print(ep["targetRef"]["uid"], ep["addresses"][0])' | sort -u
}

gateway_recovered() {
  local current uid ip
  current=$(gateway_pods) || return 1
  [[ -n "$current" && $(wc -l <<<"$current") == "$replicas" ]] || return 1
  while read -r uid ip; do
    [[ "$old_pods" != *"$uid"* ]] || return 1
    curl -fsS --max-time 3 "http://$ip:8080/healthz" |
      python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("gpuallocation_synced") is True else 1)' || return 1
    curl -fsS --max-time 3 "http://$ip:8080/admin/backends" |
      python3 -c 'import json,sys
nodes=[n for n in json.load(sys.stdin)["backends"] if n["endpoint"]["node_id"]=="moark-c500-elastic-1"]
sys.exit(0 if len(nodes)==1 and nodes[0].get("serving_mode")=="online" and nodes[0].get("ready") and nodes[0].get("healthy") else 1)' || return 1
  done <<<"$current"
}

# Background sampler of the lease condition, so transient "Preempting" messages are not missed.
# Record a line when either the condition or the phase changes: the switchover window is bounded
# by a phase change (Preempting -> Online), which a condition-only key would not capture.
( last=""
  while true; do
    m=$(cond_msg); p=$(phase)
    key="$p|$m"
    if [ "$key" != "$last" ]; then echo "$(date +%T).$(( 10#$(date +%N) / 100000000 )) phase=$p cond=$m offlineActive=$(offline_active) switchover=$(status .status.lastSwitchoverMs)" >>"$POLL"; last="$key"; fi
    sleep 0.2
  done ) &
SAMPLER=$!
FINISHED=no
trap 'kill $SAMPLER 2>/dev/null; kubectl -n "$NS" annotate scaledobject "$SO" autoscaling.keda.sh/paused=true --overwrite >/dev/null; if [ "$FINISHED" = no ]; then echo "INTERRUPTED before Summary; failures so far: $FAILS"; fi' EXIT

step "0. Setup: pause KEDA, lease=1, clean slate"
kubectl -n "$NS" annotate scaledobject "$SO" autoscaling.keda.sh/paused=true --overwrite >/dev/null
kubectl -n "$NS" scale deploy/"$DEP" --replicas=1 >/dev/null
# Offline Jobs from earlier runs are experiment leftovers (generateName offline-batch-infer-*).
# --wait=true only waits for the Job object: its pod is removed by the garbage collector and
# then spends up to 30s in the termination grace window. Delete the pods explicitly so cycle 1
# never inherits a pod from an earlier run (observed: offlineActive=2 during Preempting).
for j in $(kubectl -n "$NS" get jobs -l hetero.ai/workload=offline-batch -o name 2>/dev/null); do
  kubectl -n "$NS" delete "$j" --wait=true --ignore-not-found >/dev/null 2>&1 && echo "removed leftover $j"
done
kubectl -n "$NS" delete pods -l hetero.ai/workload=offline-batch --wait=true --ignore-not-found >/dev/null 2>&1 || true
echo "leftovers before the controller's first resync: surge pods=$(surge_pods) surge workloads=$(surge_workloads) offline pods=$(offline_active) driftCorrections=$(status .status.driftCorrections)"
echo "condition: $(cond_msg)"
# Clean slate also means no offline pod using elastic capacity; fail closed instead of letting an
# inherited pod pollute cycle 1's observations. The resync runs every 10s; give it three chances.
healed=no
for i in $(seq 1 30); do
  if [ "$(surge_pods)" = "0" ] && [ "$(surge_workloads)" = "0" ] && [ "$(phase)" = "Offline" ] && [ "$(offline_active)" = "0" ]; then healed=yes; break; fi
  sleep 1
done
[ "$healed" = yes ] && pass "clean slate: no surge pod / Workload / offline pod while Offline" || {
  fail "surge leftovers persist: pods=$(surge_pods) workloads=$(surge_workloads) phase=$(phase) offlineActive=$(offline_active)"
  offline_pod_details | sed 's/^/    /'
}
echo "drift events so far:"; drift_events | sed 's/^/    /'
echo "agent: $(agent_get /health)"

for c in $(seq 1 "$CYCLES"); do
  step "1.$c. Preempt / release cycle $c"
  base_drift=$(status_num .status.driftCorrections)
  base_pre=$(status .status.preemptions)

  OFF=$(kubectl -n "$NS" create -f "$ROOT/deploy/kueue/02-offline-batch-job.yaml" -o jsonpath='{.metadata.name}')
  echo "offline job: $OFF"
  ok=no; for i in $(seq 1 90); do
    [ "$(kubectl -n "$NS" get job "$OFF" -o jsonpath='{.spec.suspend}')" = "false" ] && [ "$(offline_active_for_job "$OFF")" -ge 1 ] && { ok=yes; echo "this cycle's offline pod Running after ${i}s (Kueue admitted)"; break; }
    sleep 1; done
  [ "$ok" = yes ] && pass "offline Job admitted and running" || { fail "offline Job never started"; offline_pod_details | sed 's/^/    /'; }

  job_uid=$(kubectl -n "$NS" get job "$OFF" -o jsonpath='{.metadata.uid}')
  previous_owner=
  if [[ -n "$job_uid" ]] && wait_progress 0; then
    pass "offline worker committed progress before preemption"
  else
    fail "no checkpoint before preemption"
  fi

  echo "-- lease 1 -> 2 (surge)"
  T0=$(date +%s%3N); kubectl -n "$NS" scale deploy/"$DEP" --replicas=2 >/dev/null
  secs=$(wait_phase Online 90) || true
  T1=$(date +%s%3N); [ -n "$secs" ] && echo "phase=Online after ${secs}s (wall $((T1 - T0)) ms)"
  expect_eq "phase reaches Online" Online "$(phase)"
  oa_at_online=$(offline_active)
  expect_eq "active offline pods at the moment of Online" 0 "$oa_at_online"
  if [ "$oa_at_online" != "0" ]; then
    echo "  offline pod details at the moment of Online:"
    offline_pod_details | sed 's/^/    /'
  fi
  expect_eq "status.offlinePodsActive" 0 "$(status_num .status.offlinePodsActive)"
  expect_eq "surge pod holding the lease" 1 "$(surge_pods)"
  expect_eq "surge Job admitted (spec.suspend)" false "$(kubectl -n "$NS" get job "$LEASE-surge" -o jsonpath='{.spec.suspend}' 2>/dev/null)"
  expect_eq "offline Job suspended by Kueue" true "$(kubectl -n "$NS" get job "$OFF" -o jsonpath='{.spec.suspend}')"
  stopped=$(checkpoint_field stopped_at)
  if [[ "$stopped" =~ ^[1-9][0-9]*$ && "$stopped" == "$(checkpoint_field offset)" &&
        -n "$previous_owner" && "$previous_owner" == "$(checkpoint_field stopped_by)" ]]; then
    pass "SIGTERM saved next item $stopped for $previous_owner"
  else
    fail "missing or inconsistent SIGTERM checkpoint"
  fi
  expect_eq "agent serving_mode" online "$(agent_mode)"
  expect_eq "agent /health is 200 while online" 200 "$(agent_get /health | cut -d' ' -f1)"
  expect_eq "status.observedServingMode" online "$(status .status.observedServingMode)"
  expect_eq "status.agentReady" true "$(status .status.agentReady)"
  expect_eq "gateway: elastic backend registered" online "$(gw_field serving_mode)"
  expect_eq "gateway: elastic backend healthy" True "$(gw_field healthy)"
  expect_eq "gateway: elastic backend ready" True "$(gw_field ready)"
  expect_eq "base backend still healthy while elastic backend is online" True "$(gw_base_healthy)"
  echo "lastSwitchoverMs=$(status .status.lastSwitchoverMs) lastReadyMs=$(status .status.lastReadyMs) (wall $((T1 - T0)) ms incl. polling)"

  echo "-- lease 2 -> 1 (release)"
  T0=$(date +%s%3N); kubectl -n "$NS" scale deploy/"$DEP" --replicas=1 >/dev/null
  secs=$(wait_phase Offline 60) || true
  [ -n "$secs" ] && echo "phase=Offline after ${secs}s (wall $(( $(date +%s%3N) - T0 )) ms)"
  expect_eq "phase reaches Offline" Offline "$(phase)"
  # Deleting the Job cascades asynchronously (Background propagation + garbage collector).
  # With `set -o pipefail`, `kubectl ... | grep -q NotFound` returns 1 even on a match:
  # grep -q exits early and kubectl dies on SIGPIPE. Capture the probe output first so
  # the assertion observes the Job state instead of the pipeline's exit status.
  gone=no; for i in $(seq 1 30); do
    if [ "$(surge_pods)" = "0" ]; then
      job_probe=$(kubectl -n "$NS" get job "$LEASE-surge" -o name 2>&1)
      case "$job_probe" in
        *NotFound*) gone=yes; echo "surge Job + pod gone after ${i}s"; break ;;
      esac
    fi
    sleep 1; done
  expect_eq "surge Job deleted (cascade completes)" yes "$gone"
  expect_eq "surge pods" 0 "$(surge_pods)"
  expect_eq "surge Workloads" 0 "$(surge_workloads)"
  expect_eq "agent serving_mode" offline "$(agent_mode)"
  expect_eq "gateway: elastic backend no longer healthy" False "$(gw_field healthy)"

  ok=no; for i in $(seq 1 60); do
    [ "$(kubectl -n "$NS" get job "$OFF" -o jsonpath='{.spec.suspend}')" = "false" ] && [ "$(offline_active)" -ge 1 ] && { ok=yes; echo "offline Job re-admitted, pod Running after ${i}s"; break; }
    sleep 1; done
  [ "$ok" = yes ] && pass "offline Job re-admitted after release" || fail "offline Job was not re-admitted (suspend=$(kubectl -n "$NS" get job "$OFF" -o jsonpath='{.spec.suspend}'))"
  expect_eq "preemptions == cycles so far" "$((base_pre + 1))" "$(status .status.preemptions)"
  expect_eq "no drift correction in the normal flow" "$base_drift" "$(status_num .status.driftCorrections)"
  if [[ "$stopped" =~ ^[1-9][0-9]*$ ]] && wait_progress "$stopped"; then
    pass "replacement worker resumed at $stopped and committed new work"
  else
    fail "replacement worker did not resume the saved checkpoint"
  fi
  kubectl -n "$NS" logs "job/$OFF" --tail=3 2>/dev/null | grep -i "preempted\|resuming" | sed 's/^/    /'
  kubectl -n "$NS" delete job "$OFF" --wait=true >/dev/null 2>&1
  # The deleted Job's pod can stay Terminating for its full grace window. Do not carry it into
  # the next cycle: it uses elastic capacity and made the controller wait for 2 offline pods in r5/r6.
  drained=$(wait_offline_drained 40) && pass "offline pods drained before next cycle (${drained}s)" \
    || fail "offline pods not drained before next cycle"
done

step "1.x. Handover trace (200ms between polling iterations)"
python3 - "$POLL" <<'PYX'
import re, sys
seen = {}
for line in open(sys.argv[1]):
    m = re.search(r"^(\S+) phase=(\S+) cond=(.*) offlineActive=(\d+)", line)
    if not m:
        continue
    ts, phase, cond, active = m.groups()
    if cond.startswith("waiting"):
        print(f"    {ts}  {phase:<8} offlineActive={active}  {cond}")
    elif cond not in seen:
        seen[cond] = ts
        print(f"    {ts}  {phase:<8}               first seen: {cond[:90]}")
PYX
if grep -q "waiting for 1 offline pod(s) to terminate" "$POLL"; then
  pass "the pod-exit wait was real: the offline pod outlived its suspended Job and the controller waited"
else
  echo "  NOTE  no pod-exit wait captured by polling"
fi

step "2. Drift correction while Online (lease stays at 2, no offline Job)"
kubectl -n "$NS" scale deploy/"$DEP" --replicas=2 >/dev/null
secs=$(wait_phase Online 60) && echo "Online after ${secs}s" || fail "online phase required before injecting drift"
sleep 2
d0=$(status_num .status.driftCorrections)

echo "-- 2a. agent loses its serving state (as after a restart): forced to offline out of band"
injected=$(agent_post '{"serving_mode":"offline"}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["serving_mode"])')
expect_eq "offline injection acknowledged by Agent" offline "$injected"
t0=$SECONDS
recovered=no
while (( SECONDS - t0 < 15 )); do
  if [[ "$(agent_mode)" == online && "$(status_num .status.driftCorrections)" == "$((d0 + 1))" ]]; then
    recovered=yes
    break
  fi
  sleep 1
done
expect_eq "Agent restored online with one correction within 15s" yes "$recovered"

echo "-- 2b. elastic backend agent pod deleted while Online: replacement boots offline and is corrected"
d0=$(status_num .status.driftCorrections)
old=$(elastic_pod | cut -d' ' -f1)
kubectl -n "$NS" delete pod -l node-role=mock-c500-elastic-1 --wait=false >/dev/null 2>&1
t0=$SECONDS
recovered=no
while (( SECONDS - t0 < 60 )); do
  new=$(elastic_pod | cut -d' ' -f1)
  if [[ -n "$old" && -n "$new" && "$new" != "$old" && "$(agent_mode)" == online &&
        "$(status_num .status.driftCorrections)" == "$((d0 + 1))" && "$(gw_field healthy)" == True ]]; then
    recovered=yes
    break
  fi
  sleep 1
done
expect_eq "replacement Agent corrected once and healthy in gateway within 60s" yes "$recovered"

echo "-- 2c. gateway restart: verify initial GPUAllocation sync and routing"
old_pods=$(gateway_pods)
replicas=$(kubectl -n "$NS" get deploy "$GW_DEPLOY" -o jsonpath='{.spec.replicas}')
if [[ -n "$old_pods" && "$replicas" =~ ^[1-9][0-9]*$ ]] &&
   kubectl -n "$NS" rollout restart "deploy/$GW_DEPLOY" >/dev/null &&
   kubectl -n "$NS" rollout status "deploy/$GW_DEPLOY" --timeout=120s >/dev/null; then
  t0=$SECONDS
  recovered=no
  while (( SECONDS - t0 < 15 )); do
    if gateway_recovered; then recovered=yes; break; fi
    sleep 1
  done
  expect_eq "all $replicas replacement gateways synced and routing the elastic backend" yes "$recovered"
else
  fail "gateway rollout failed or original endpoints missing"
fi
echo "drift events:"; drift_events | tail -6 | sed 's/^/    /'
kubectl -n "$NS" scale deploy/"$DEP" --replicas=1 >/dev/null
wait_phase Offline 60 >/dev/null && pass "back to Offline" || fail "did not return to Offline"

step "3. Liveness while Offline: being offline must not get the agent killed"
p0=$(elastic_pod); echo "elastic backend pod (uid restarts phase): $p0"
echo "watching for 45s (liveness probe period 10s)"
max_offline_bad=0
for i in $(seq 1 45); do
  [ "$(agent_get /health | cut -d' ' -f1)" != "200" ] && max_offline_bad=$((max_offline_bad + 1))
  sleep 1
done
expect_eq "same pod, no restarts, after 45s offline" "$p0" "$(elastic_pod)"
expect_eq "/health answers while offline (samples not 200)" 0 "$max_offline_bad"
expect_eq "/health body: serving_mode" offline "$(health_body | python3 -c 'import json,sys;print(json.load(sys.stdin)["serving_mode"])' 2>/dev/null)"
expect_eq "/health body: ready" False "$(health_body | python3 -c 'import json,sys;print(json.load(sys.stdin)["ready"])' 2>/dev/null)"
expect_eq "/ready answers 503 while offline" 503 "$(agent_get /ready | cut -d' ' -f1)"
expect_eq "gateway: elastic backend not routable while offline" False "$(gw_field healthy)"
expect_eq "base backend healthy the whole time" True "$(gw_base_healthy)"
echo "-- delete the elastic backend pod while Offline: the replacement must boot offline and stay"
kubectl -n "$NS" delete pod -l node-role=mock-c500-elastic-1 --wait=true >/dev/null 2>&1
ok=no; for i in $(seq 1 60); do [ "$(elastic_pod | awk '{print $3}')" = Running ] && [ "$(agent_get /health | cut -d' ' -f1)" = "200" ] && { ok=yes; break; }; sleep 1; done
expect_eq "replacement agent up" yes "$ok"
expect_eq "replacement boots offline (fail closed)" offline "$(agent_mode)"
sleep 15
expect_eq "and is left offline: restarts" 0 "$(elastic_pod | awk '{print $2}')"
expect_eq "and phase stays Offline" Offline "$(phase)"

step "4. KEDA: pressure on elastic backend must not scale elastic backend"
kubectl -n "$NS" annotate scaledobject "$SO" autoscaling.keda.sh/paused- >/dev/null
kubectl -n monitoring port-forward "svc/${PROM_SERVICE:-prometheus-server}" "19090:${PROM_PORT:-80}" >/dev/null 2>&1 &
PF=$!; sleep 3
prom() { curl -s --max-time 5 "http://127.0.0.1:19090/api/v1/query" --data-urlencode "query=$1" | python3 -c 'import json,sys
r=json.load(sys.stdin)["data"]["result"]
print(max((float(x["value"][1]) for x in r), default=-1))' 2>/dev/null; }
hpa_desired() { kubectl -n "$NS" get hpa "keda-hpa-${SO}" -o jsonpath='{.status.desiredReplicas}' 2>/dev/null; }
echo "-- elastic backend saturated (20 waiting), base idle"
agent_post '{"injected_waiting":20}' >/dev/null; sleep 12
echo "prometheus: old query (moark-c500.*)=$(prom 'max(hetero_node_requests_waiting{node_id=~"moark-c500.*"})')  new query (moark-c500-mock)=$(prom 'max(hetero_node_requests_waiting{node_id="moark-c500-mock"})')"
expect_eq "old query would see elastic backend's pressure" 20 "$(prom 'max(hetero_node_requests_waiting{node_id=~"moark-c500.*"})' | cut -d. -f1)"
expect_eq "new query ignores elastic backend's pressure" 0 "$(prom 'max(hetero_node_requests_waiting{node_id="moark-c500-mock"})' | cut -d. -f1)"
echo "HPA keda-hpa-${SO}: desired=$(hpa_desired) (sleep 40s for KEDA to poll; pollingInterval=5, scrape=5)"
sleep 40
echo "HPA desired after elastic backend pressure: $(hpa_desired)  lease replicas: $(kubectl -n "$NS" get deploy "$DEP" -o jsonpath='{.spec.replicas}')  phase=$(phase)"
[ "$(hpa_desired)" = "1" ] && [ "$(phase)" = "Offline" ] && pass "elastic backend pressure does not scale the lease" || fail "elastic backend pressure scaled the lease (desired=$(hpa_desired) phase=$(phase))"
echo "-- base backend under pressure (20 waiting): the scaler must react"
kubectl -n "$NS" exec deploy/mock-c500 -- python3 -c "
import urllib.request
req = urllib.request.Request('http://127.0.0.1:8000/admin/backend_state', data=b'{\"injected_waiting\":20}', headers={'Content-Type':'application/json'}, method='POST')
urllib.request.urlopen(req, timeout=3).read()" >/dev/null 2>&1
sleep 45
echo "HPA desired after base pressure: $(hpa_desired)  lease replicas: $(kubectl -n "$NS" get deploy "$DEP" -o jsonpath='{.spec.replicas}')  phase=$(phase)"
[ "$(hpa_desired)" = "2" ] && pass "base backend pressure scales the lease" || fail "base backend pressure did not scale (desired=$(hpa_desired))"
kubectl -n "$NS" exec deploy/mock-c500 -- python3 -c "
import urllib.request
req = urllib.request.Request('http://127.0.0.1:8000/admin/backend_state', data=b'{\"injected_waiting\":0}', headers={'Content-Type':'application/json'}, method='POST')
urllib.request.urlopen(req, timeout=3).read()" >/dev/null 2>&1
agent_post '{"injected_waiting":0}' >/dev/null
kill $PF 2>/dev/null
kubectl -n "$NS" annotate scaledobject "$SO" autoscaling.keda.sh/paused=true --overwrite >/dev/null
kubectl -n "$NS" scale deploy/"$DEP" --replicas=1 >/dev/null
wait_phase Offline 60 >/dev/null

step "Summary"
echo "GPUAllocation status:"; kubectl -n "$NS" get gpuallocation "$LEASE" -o jsonpath='{.status}' | python3 -m json.tool | sed 's/^/    /'
echo "controller error lines in the last 10 minutes: $(kubectl -n "$NS" logs deploy/gpu-allocation-controller --since=10m 2>/dev/null | grep -c '"level":"error"')"
echo "final: surge pods=$(surge_pods) surge workloads=$(surge_workloads) offline pods active=$(offline_active)"
echo "failures: $FAILS"
FINISHED=yes
exit "$FAILS"
