#!/usr/bin/env bash
# Live validation of the gateway circuit-breaker fix (branch feature/proxy-breaker-fix).
# Run on the host:  bash ~/kube-hetero-ai/deploy/e2e/run_breaker.sh
#
# a client hanging up before the upstream answers must NOT mark the backend unhealthy.
set -uo pipefail
NS=kube-hetero-ai
GW=$(kubectl -n "$NS" get svc gateway -o jsonpath='{.spec.clusterIP}:{.spec.ports[0].port}')
FAILS=0
fail(){ echo "  FAIL  $*"; FAILS=$((FAILS+1)); }
step() { echo; echo "=================== $* ==================="; }

step "1. Deploy a slow-but-healthy fake agent (serves only 'slow-model', chat sleeps 60s)"
kubectl -n "$NS" delete deployment/slow-agent service/slow-agent --ignore-not-found >/dev/null || exit 1
cat <<'EOF' | kubectl apply -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: { name: slow-agent, namespace: kube-hetero-ai }
spec:
  replicas: 1
  selector: { matchLabels: { app: slow-agent } }
  template:
    metadata: { labels: { app: slow-agent } }
    spec:
      containers:
        - name: agent
          image: python:3.10-slim
          ports: [{ containerPort: 8000 }]
          command: ["python", "-c"]
          args:
            - |
              import json, time
              from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
              HEALTH = json.dumps({"status":"ok","node_id":"slow-node","serving_mode":"online","gpu_model":"MetaX-C500-64G","vendor":"metax","served_models":["slow-model"],"vram_total_gb":64}).encode()
              METRICS = b"hetero_gpu_mem_total_bytes 68719476736\nhetero_node_rtt_ms 30\n"
              class H(BaseHTTPRequestHandler):
                  def log_message(self, *a): pass
                  def _send(self, code, body, ctype):
                      self.send_response(code); self.send_header("Content-Type", ctype); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
                  def do_GET(self):
                      if self.path == "/health": return self._send(200, HEALTH, "application/json")
                      if self.path == "/metrics": return self._send(200, METRICS, "text/plain")
                      self._send(404, b"{}", "application/json")
                  def do_POST(self):
                      n = int(self.headers.get("Content-Length") or 0); self.rfile.read(n)
                      time.sleep(60)  # upstream is "thinking"
                      self._send(200, json.dumps({"id":"slow","choices":[{"message":{"content":"late"}}],"usage":{"prompt_tokens":5,"completion_tokens":1}}).encode(), "application/json")
              ThreadingHTTPServer(("0.0.0.0", 8000), H).serve_forever()
---
apiVersion: v1
kind: Service
metadata: { name: slow-agent, namespace: kube-hetero-ai }
spec: { selector: { app: slow-agent }, ports: [{ port: 8000, targetPort: 8000 }] }
EOF
kubectl -n "$NS" rollout status deploy/slow-agent --timeout=120s

step "2. Register slow-node in the gateway and create a tenant"
curl -s --max-time 5 -X POST "$GW/admin/nodes/register" -H 'Content-Type: application/json' \
  -d '{"node_id":"slow-node","url":"http://slow-agent.kube-hetero-ai.svc.cluster.local:8000","vendor":"metax","gpu_model":"MetaX-C500-64G","region":"test","preemptible":true}'; echo
curl -s --max-time 5 -X POST "$GW/admin/tenants/t-breaker/quota" -H 'Content-Type: application/json' \
  -d '{"api_key":"k-breaker","rpm_limit":600,"tpm_limit":200000,"balance_tokens":1000000}'; echo
backends() { curl -s --max-time 5 "$GW/admin/backends" | python3 -c '
import json, sys
for b in json.load(sys.stdin)["backends"]:
    print("  %-22s healthy=%s mode=%s ready=%s err=%s" % (
        b["endpoint"]["node_id"], b["healthy"], b["serving_mode"], b.get("ready"), b.get("last_error", "")))'; }
echo "waiting for slow-node to become healthy in gateway..."
for i in $(seq 1 20); do
  if curl -s --max-time 5 "$GW/admin/backends" | python3 -c 'import json,sys; b=[x for x in json.load(sys.stdin)["backends"] if x["endpoint"]["node_id"]=="slow-node"]; sys.exit(0 if b and b[0]["healthy"] else 1)'; then
    break
  fi
  sleep 1
done
echo "backends before:"; backends

step "3. Client hangs up after 2s while the upstream is still 'thinking' (stream + unary)"
BODY_STREAM='{"model":"slow-model","stream":true,"max_tokens":16,"messages":[{"role":"user","content":"hello"}]}'
BODY_UNARY='{"model":"slow-model","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}'
for i in 1 2 3; do
  code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 -X POST "$GW/v1/chat/completions" -H "Authorization: Bearer k-breaker" -H 'Content-Type: application/json' -d "$BODY_STREAM"); rc=$?
  echo "  stream attempt $i: curl rc=$rc http=$code (rc=28 => client-side timeout = hang-up)"
done
code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 -X POST "$GW/v1/chat/completions" -H "Authorization: Bearer k-breaker" -H 'Content-Type: application/json' -d "$BODY_UNARY"); rc=$?
echo "  unary attempt: curl rc=$rc http=$code"
sleep 1

step "4. Backend must still be healthy (pre-fix: tripped to false by the client hang-up)"
for i in $(seq 1 8); do curl -s --max-time 5 "$GW/admin/backends" | grep -q '"node_id":"slow-node"' && break; sleep 1; done
if curl -s --max-time 5 "$GW/admin/backends" | python3 -c 'import json,sys
slow=[b for b in json.load(sys.stdin)["backends"] if b["endpoint"]["node_id"]=="slow-node"]
sys.exit(0 if slow and slow[0]["healthy"] else 1)'; then
  echo "  PASS  slow-node healthy after 3 client hang-ups"
else
  fail "slow-node unhealthy after client hang-ups"
fi

echo "backends after:"; backends

step "5. Billing: usage_records must show status 499 + disconnected=true and a full refund"
kubectl -n "$NS" exec deploy/postgres -- sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "select status_code, disconnected, total_tokens, count(*) from usage_records where tenant_id='"'"'t-breaker'"'"' group by 1,2,3 order by 1"' 2>&1
kubectl -n "$NS" exec deploy/postgres -- sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "select balance_tokens, frozen_tokens, total_used_tokens from tenant_quotas where tenant_id='"'"'t-breaker'"'"'"' 2>&1
echo "expected: 499 rows with disconnected=t and total_tokens=0; balance unchanged at 1000000, frozen 0"

step "6. Cleanup slow agent (tenant t-breaker left in place as evidence)"
kubectl -n "$NS" delete deployment/slow-agent service/slow-agent --ignore-not-found >/dev/null || fail "slow-agent cleanup failed"

step "7. Verdict"
ROWS=$(kubectl -n "$NS" exec deploy/postgres -- sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "select count(*) from usage_records where tenant_id='"'"'t-breaker'"'"' and status_code=499 and disconnected and total_tokens=0"' 2>/dev/null | tr -d '[:space:]')
BAL=$(kubectl -n "$NS" exec deploy/postgres -- sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "select balance_tokens from tenant_quotas where tenant_id='"'"'t-breaker'"'"'"' 2>/dev/null | tr -d '[:space:]')
[ "${ROWS:-0}" -ge 4 ] && echo "  PASS  $ROWS usage rows are 499 + disconnected + 0 tokens" || fail "only ${ROWS:-0} rows settled as 499/disconnected/0"
[ "$BAL" = "1000000" ] && echo "  PASS  balance unchanged (1000000)" || fail "balance=$BAL, want 1000000"
echo "summary: $FAILS failures"; exit "$FAILS"
