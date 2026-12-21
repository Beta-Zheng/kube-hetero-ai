#!/usr/bin/env bash
# One-off probe for the switchover window (C-2-C1). NOT part of the E2E main flow.
#
# Question: after completeSurge has checked offlinePodsActive == 0, the controller performs two
# remote calls (SetSlotMode, RegisterNode) and only then writes phase=Online. Can a pod that
# appears inside that window survive into Online without being observed?
#
# Method: inject a pod carrying the offline-batch label (no Kueue queue, no elastic-gpu request, so
# it is a control-plane-only "ghost"), scale the lease to 2, sample phase / condition /
# status.offlinePodsActive / actual pods every 200ms, remove the injected pod at three different
# times, and record whether phase=Online was ever sampled while the injected pod was still alive.
#
# Safe by construction: flock, preflight (no E2E wrapper, clean backend, KEDA paused), trap that
# scales back to 1 and deletes every injected object. DRY_RUN=1 only prints the command list.
#
# Usage: bash deploy/e2e/probe_switchover_race.sh [rounds]   (stdout = JSON conclusion)
set -uo pipefail
NS=kube-hetero-ai
LEASE=c500-slot-1
DEP=online-slot-lease
SO=c500-online-slot-scaler
ROUNDS="${1:-3}"
HOLDS=(2 8 25)
LOCK=/tmp/kha_switchover_probe.lock
SUMMARY=/tmp/kha_probe_summary.tsv

if [ "${DRY_RUN:-0}" = "1" ]; then
  cat <<'PLAN'
C-2-C1 probe: command list (DRY_RUN=1, no cluster writes performed)
  0. flock -n /tmp/kha_switchover_probe.lock; fail with 91 if busy
  1. preflight (read only): no run_e2e.sh / kha_e2e_* wrapper, offline jobs=0, offline pods=0,
     surge pods=0, online-slot-lease replicas=1, KEDA paused=true, gpuallocation phase=Offline
  2. per round r (hold = 2s / 8s / 25s):
     kubectl apply -f -   (Pod kha-probe-offline-rN, ns kube-hetero-ai,
                           label hetero.ai/workload=offline-batch, image python:3.10-slim,
                           command sleep, no elastic-gpu request, restartPolicy Never)
     wait for pod phase=Running (max 30s)
     start 200ms sampler -> /tmp/kha_probe_rN.log
       (phase / SurgeReady message / status.offlinePodsActive / pod name:phase list)
     kubectl scale deploy/online-slot-lease --replicas=2
     sleep <hold>; kubectl delete pod kha-probe-offline-rN --wait=false
     wait for gpuallocation phase=Online (max 75s), then sample 3s more
     kubectl scale deploy/online-slot-lease --replicas=1; wait for phase=Offline
     wait for surge-pod cascade to drain (max 40s)
     kubectl delete pod kha-probe-offline-rN --wait=false; wait until NotFound
  3. trap on EXIT: kill sampler, scale replicas=1, delete all injected pods and the surge Job,
     keep KEDA paused=true
  4. stdout: JSON with per-round results and a reproduced true/false conclusion
PLAN
  exit 0
fi

exec 9>"$LOCK"
flock -n 9 || { echo "another probe holds $LOCK" >&2; exit 91; }

log() { echo "$*" >&2; }
phase_now() { kubectl -n "$NS" get gpuallocation "$LEASE" -o jsonpath='{.status.phase}' 2>/dev/null; }
SP=""

cleanup() {
  [ -n "$SP" ] && kill "$SP" 2>/dev/null || true
  kubectl -n "$NS" scale deploy/"$DEP" --replicas=1 >/dev/null 2>&1 || true
  for r in $(seq 1 "$ROUNDS"); do
    kubectl -n "$NS" delete pod "kha-probe-offline-r$r" --wait=false --ignore-not-found >/dev/null 2>&1 || true
  done
  kubectl -n "$NS" delete job "$LEASE-surge" --wait=false --ignore-not-found >/dev/null 2>&1 || true
  kubectl -n "$NS" annotate scaledobject "$SO" autoscaling.keda.sh/paused=true --overwrite >/dev/null 2>&1 || true
}
preflight() {
  local w j p s r k ph targets
  # A paused ScaledObject can still have an HPA that overwrites manual scaling.
  targets=$(kubectl -n "$NS" get hpa -o jsonpath='{range .items[*]}{.spec.scaleTargetRef.kind}/{.spec.scaleTargetRef.name}{"\n"}{end}') || return 1
  if grep -Fxq "Deployment/$DEP" <<<"$targets"; then
    log "HPA still targets $DEP; manual scaling is not isolated"
    return 1
  fi
  w=$(pgrep -fc 'run_e2e\.sh|kha_e2e_.*\.sh' || true)
  j=$(kubectl -n "$NS" get jobs -l hetero.ai/workload=offline-batch -o name 2>/dev/null | wc -l)
  p=$(kubectl -n "$NS" get pods -l hetero.ai/workload=offline-batch -o name 2>/dev/null | wc -l)
  s=$(kubectl -n "$NS" get pods -l hetero.ai/workload=online-surge -o name 2>/dev/null | wc -l)
  r=$(kubectl -n "$NS" get deploy "$DEP" -o jsonpath='{.spec.replicas}' 2>/dev/null)
  k=$(kubectl -n "$NS" get scaledobject "$SO" -o jsonpath='{.metadata.annotations.autoscaling\.keda\.sh/paused}' 2>/dev/null)
  ph=$(phase_now)
  log "preflight: wrappers=$w offlineJobs=$j offlinePods=$p surgePods=$s replicas=$r kedaPaused=$k phase=$ph"
  [ "$w" = "0" ] && [ "$j" = "0" ] && [ "$p" = "0" ] && [ "$s" = "0" ] &&
    [ "$r" = "1" ] && [ "$k" = "true" ] && [ "$ph" = "Offline" ]
}

sampler() {
  local out="$1" last="" key p c a pods
  : >"$out"
  while true; do
    p=$(phase_now)
    c=$(kubectl -n "$NS" get gpuallocation "$LEASE" -o jsonpath='{.status.conditions[?(@.type=="SurgeReady")].message}' 2>/dev/null)
    a=$(kubectl -n "$NS" get gpuallocation "$LEASE" -o jsonpath='{.status.offlinePodsActive}' 2>/dev/null)
    pods=$(kubectl -n "$NS" get pods -l hetero.ai/workload=offline-batch \
      -o jsonpath='{range .items[*]}{.metadata.name}:{.status.phase}{","}{end}' 2>/dev/null)
    key="$p|$c|$a|$pods"
    if [ "$key" != "$last" ]; then
      echo "$(date +%T).$(( 10#$(date +%N) / 100000000 )) phase=$p cond=$c statusOfflinePodsActive=$a pods=$pods" >>"$out"
      last="$key"
    fi
    sleep 0.2
  done
}

run_round() {
  local r="$1" hold="$2" pod out ok online race waits lines probe i
  pod="kha-probe-offline-r$r"
  out="/tmp/kha_probe_r$r.log"
  log "--- round $r: inject $pod, hold ${hold}s ---"

  kubectl -n "$NS" apply -f - >/dev/null <<EOF || { log "inject failed"; return 1; }
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: $NS
  labels:
    hetero.ai/workload: offline-batch
    kha.probe/injected: "true"
spec:
  restartPolicy: Never
  containers:
    - name: holder
      image: python:3.10-slim
      imagePullPolicy: IfNotPresent
      command: ["python", "-c", "import time; time.sleep(3600)"]
EOF

  ok=no
  for i in $(seq 1 30); do
    [ "$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ] && { ok=yes; break; }
    sleep 1
  done
  [ "$ok" = yes ] || { log "injected pod did not reach Running"; return 1; }

  sampler "$out" & SP=$!
  kubectl -n "$NS" scale deploy/"$DEP" --replicas=2 >/dev/null
  sleep "$hold"
  kubectl -n "$NS" delete pod "$pod" --wait=false --ignore-not-found >/dev/null 2>&1 || true

  online=no
  for i in $(seq 1 75); do
    [ "$(phase_now)" = "Online" ] && { online=yes; log "round $r: Online after ${i}s"; break; }
    sleep 1
  done
  sleep 3
  kill "$SP" 2>/dev/null; wait "$SP" 2>/dev/null || true
  SP=""

  # Reproduced = a phase=Online sample in which the injected pod is still present and not
  # terminated. Only the injected pod carries this exact name prefix.
  race=$(awk -v pfx="$pod:" '
    /phase=Online/ {
      s = index($0, pfx)
      if (s == 0) next
      rest = substr($0, s + length(pfx))
      ph = rest
      sub(/[, ].*/, "", ph)
      if (ph != "" && ph != "Succeeded" && ph != "Failed") { print; exit }
    }' "$out")
  waits=$(grep -c 'waiting for' "$out" 2>/dev/null || true)
  lines=$(wc -l <"$out")
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$r" "$hold" "$online" \
    "$([ -n "$race" ] && echo yes || echo no)" "${waits:-0}" "${lines:-0}" >>"$SUMMARY"
  [ -n "$race" ] && log "round $r: REPRODUCED -> $race" || log "round $r: no Online-while-injected sample (waits=$waits lines=$lines)"

  kubectl -n "$NS" scale deploy/"$DEP" --replicas=1 >/dev/null 2>&1 || true
  for i in $(seq 1 60); do
    [ "$(phase_now)" = "Offline" ] && break
    sleep 1
  done
  # Background cascade: the surge pod can linger for its grace window and would fail the next
  # round's preflight. Wait for it here (capture first, no grep -q under pipefail).
  for i in $(seq 1 40); do
    [ "$(kubectl -n "$NS" get pods -l hetero.ai/workload=online-surge -o name 2>/dev/null | wc -l)" = "0" ] && break
    sleep 1
  done
  kubectl -n "$NS" delete pod "$pod" --wait=false --ignore-not-found >/dev/null 2>&1 || true
  for i in $(seq 1 40); do
    probe=$(kubectl -n "$NS" get pod "$pod" -o name 2>&1)
    case "$probe" in *NotFound*) break ;; esac
    sleep 1
  done
  return 0
}

if ! preflight; then log "preflight failed; aborting without writes"; exit 92; fi
trap cleanup EXIT
: >"$SUMMARY"
rc=0
for r in $(seq 1 "$ROUNDS"); do
  hold="${HOLDS[$((r - 1))]:-8}"
  run_round "$r" "$hold" || { log "round $r failed"; rc=1; }
  if ! preflight; then log "round $r left the cluster dirty; stopping"; rc=1; break; fi
done

python3 - "$SUMMARY" "$ROUNDS" <<'PY' || rc=1
import json, sys
rows = []
reproduced = False
with open(sys.argv[1]) as f:
    for line in f:
        parts = line.rstrip("\n").split("\t")
        if len(parts) < 6:
            continue
        r, hold, online, race, waits, lines = parts[:6]
        rows.append({
            "round": int(r),
            "hold_seconds": int(hold),
            "reached_online": online == "yes",
            "online_while_injected_pod_alive": race == "yes",
            "preempting_samples": int(waits or 0),
            "sample_lines": int(lines or 0),
        })
        reproduced = reproduced or race == "yes"
complete = len(rows) == int(sys.argv[2]) and all(r["reached_online"] and r["sample_lines"] for r in rows)
print(json.dumps({
    "complete": complete,
    "stage": "C-2-C1: switchover window probe (injected offline-labelled pod)",
    "head": "probe_switchover_race.sh",
    "method": "3 rounds with injection hold 2/8/25s; 200ms sampling of phase, SurgeReady message, status.offlinePodsActive and actual pod phases; injected pod carries only the offline-batch label (no Kueue queue, no elastic-gpu request).",
    "rounds": rows,
    "reproduced": reproduced,
    "window_note": "completeSurge checks offlinePodsActive==0, then calls SetSlotMode/RegisterNode, then writes phase=Online in the SAME reconcile. There is no externally visible intermediate state, so an external probe cannot reliably inject inside that window; unit-level injection into fakeRemote would be required to force it.",
    "verdict": "early admission observed" if reproduced else (
        "no early admission sampled" if complete else "inconclusive: missing samples or Online transition"
    ),
}, indent=2))
if reproduced or not complete:
    sys.exit(1)
PY
exit "$rc"
