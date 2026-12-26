#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CTX="kind-crm-cloudnative"
BASE_URL="http://localhost:18080"

banner() { echo -e "\n\033[1;32m=== $1 ===\033[0m"; }
info()   { echo -e "\033[1;33m--> $1\033[0m"; }

kubectl config use-context "${CTX}" >/dev/null

banner "STRATEGY 1 — Rolling Update (v1 -> v2) with Zero-Downtime Probe + Rollback"
info "Starting continuous background probe against /api/customers..."
PROBE_LOG="/tmp/crm_rolling_probe.log"
rm -f "${PROBE_LOG}"
(
  for i in $(seq 1 60); do
    CODE=$(curl -s -o /dev/null -w "%{http_code}" "${BASE_URL}/api/customers")
    echo "${CODE}" >> "${PROBE_LOG}"
    sleep 0.5
  done
) &
PROBE_PID=$!

info "Triggering atomic Rolling Update on customer-service & crm-gateway (v1 -> v2, maxUnavailable=0, maxSurge=1)..."
kubectl -n crm patch deployment customer-service --type='strategic' -p '{"spec":{"template":{"metadata":{"labels":{"version":"v2"}},"spec":{"containers":[{"name":"customer-service","image":"crm-customer-service:v2","env":[{"name":"APP_VERSION","value":"v2"}]}]}}}}'
kubectl -n crm patch deployment crm-gateway --type='strategic' -p '{"spec":{"template":{"metadata":{"labels":{"version":"v2"}},"spec":{"containers":[{"name":"crm-gateway","image":"crm-gateway:v2","env":[{"name":"APP_VERSION","value":"v2"}]}]}}}}'

kubectl -n crm rollout status deployment/customer-service --timeout=180s
kubectl -n crm rollout status deployment/crm-gateway --timeout=180s
sleep 3

kill "${PROBE_PID}" 2>/dev/null || true
wait "${PROBE_PID}" 2>/dev/null || true

TOTAL_REQ=$(wc -l < "${PROBE_LOG}")
OK_REQ=$(grep -c '^200$' "${PROBE_LOG}" || true)
FAIL_REQ=$((TOTAL_REQ - OK_REQ))
echo "Zero-Downtime Probe Result: ${OK_REQ}/${TOTAL_REQ} HTTP 200 (failures=${FAIL_REQ})"

info "Verifying v2 backward-compatible feature (loyalty_tier + v2 banner):"
curl -sf --retry 5 --retry-delay 1 --retry-all-errors "${BASE_URL}/api/info" | python3 -m json.tool
curl -sf --retry 5 --retry-delay 1 --retry-all-errors "${BASE_URL}/api/customers" | python3 -c "
import sys, json
d = json.load(sys.stdin)
print('Served by version:', d['version'], '| sample customer:', d['customers'][0] if d['customers'] else 'none')
"

info "Demonstrating Rollback (v2 -> v1) via kubectl rollout undo..."
kubectl -n crm rollout history deployment/customer-service
kubectl -n crm rollout undo deployment/customer-service
kubectl -n crm rollout undo deployment/crm-gateway
kubectl -n crm rollout status deployment/customer-service --timeout=180s
kubectl -n crm rollout status deployment/crm-gateway --timeout=180s
sleep 2
echo "Post-rollback gateway version:"
curl -sf --retry 5 --retry-delay 1 --retry-all-errors "${BASE_URL}/api/info" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['version'], '-', d['banner'])"

banner "STRATEGY 2 — Canary Deployment (Progressive Traffic Split v1 + v2)"
info "Deploying 1 canary replica of crm-gateway:v2 alongside 2 stable v1 replicas (~33% canary traffic)..."
kubectl apply -f "${ROOT_DIR}/k8s/deployments/canary-crm-gateway-v2.yaml"
kubectl -n crm rollout status deployment/crm-gateway-canary --timeout=150s

info "Sending 18 requests to crm-gateway and counting version distribution:"
python3 - <<'PY'
import urllib.request, json
from collections import Counter
counts = Counter()
for _ in range(18):
    with urllib.request.urlopen("http://localhost:18080/api/info", timeout=3) as r:
        counts[json.loads(r.read())["version"]] += 1
print("Canary traffic split:", dict(counts))
PY

info "Cleaning up Canary deployment..."
kubectl delete -f "${ROOT_DIR}/k8s/deployments/canary-crm-gateway-v2.yaml" --wait=false

banner "STRATEGY 3 — Blue-Green Deployment (Instant Cutover & Instant Rollback)"
info "Deploying parallel Blue (v1-blue) and Green (v2-green) environments..."
kubectl apply -f "${ROOT_DIR}/k8s/deployments/blue-green-customer.yaml"
kubectl -n crm rollout status deployment/customer-service-blue --timeout=150s
kubectl -n crm rollout status deployment/customer-service-green --timeout=150s

GW_POD=$(kubectl -n crm get pods -l app=crm-gateway,track=stable -o jsonpath='{.items[0].metadata.name}')
info "1) Traffic currently routed to BLUE:"
kubectl -n crm exec "${GW_POD}" -c crm-gateway -- \
  python3 -c "import urllib.request; print(urllib.request.urlopen('http://customer-bg-svc.crm.svc.cluster.local:8001/version').read().decode())"

info "2) Instant cutover: patching Service selector slot=blue -> slot=green..."
kubectl -n crm patch service customer-bg-svc -p '{"spec":{"selector":{"app":"customer-bg","slot":"green"}}}'
sleep 1
kubectl -n crm exec "${GW_POD}" -c crm-gateway -- \
  python3 -c "import urllib.request; print(urllib.request.urlopen('http://customer-bg-svc.crm.svc.cluster.local:8001/version').read().decode())"

info "3) Instant rollback: patching Service selector slot=green -> slot=blue..."
kubectl -n crm patch service customer-bg-svc -p '{"spec":{"selector":{"app":"customer-bg","slot":"blue"}}}'
sleep 1
kubectl -n crm exec "${GW_POD}" -c crm-gateway -- \
  python3 -c "import urllib.request; print(urllib.request.urlopen('http://customer-bg-svc.crm.svc.cluster.local:8001/version').read().decode())"

info "Cleaning up Blue-Green demo resources..."
kubectl delete -f "${ROOT_DIR}/k8s/deployments/blue-green-customer.yaml" --wait=false
echo -e "\n\033[1;32mAll 3 deployment strategies (Rolling+Rollback, Canary, Blue-Green) verified!\033[0m"
