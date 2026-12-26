#!/usr/bin/env bash
set -euo pipefail

CTX="kind-crm-cloudnative"
BASE_URL="http://localhost:18080"

banner() { echo -e "\n\033[1;36m=== $1 ===\033[0m"; }
info()   { echo -e "\033[1;33m--> $1\033[0m"; }

kubectl config use-context "${CTX}" >/dev/null

banner "1. Capacity Planning Check (Sized to Host Machine)"
kubectl -n crm describe resourcequota crm-capacity-quota
echo ""
kubectl top nodes 2>/dev/null || echo "(Metrics Server still warming up — retry in 15s)"
kubectl -n crm top pods 2>/dev/null || true

banner "2. Starting & Stopping a Microservice (deal-service)"
info "Stopping deal-service (replicas=0)..."
kubectl -n crm scale deployment/deal-service --replicas=0
kubectl -n crm wait --for=delete pod -l app=deal-service --timeout=60s || true
curl -sf "${BASE_URL}/api/status" | python3 -m json.tool

info "Restarting deal-service (replicas=2)..."
kubectl -n crm scale deployment/deal-service --replicas=2
kubectl -n crm rollout status deployment/deal-service --timeout=120s
curl -sf "${BASE_URL}/api/status" | python3 -m json.tool

banner "3. Manual Kubernetes Replica Management across Worker Nodes"
info "Scaling deal-service up to 4 replicas (bounded by crm-capacity-quota)..."
kubectl -n crm scale deployment/deal-service --replicas=4
kubectl -n crm rollout status deployment/deal-service --timeout=120s
kubectl -n crm get pods -l app=deal-service -o wide

info "Scaling deal-service back to 2 replicas..."
kubectl -n crm scale deployment/deal-service --replicas=2
kubectl -n crm rollout status deployment/deal-service --timeout=120s

banner "4. Kubernetes HorizontalPodAutoscaler (HPA) Live Load Demo"
kubectl -n crm get hpa
info "Generating CPU load on customer-service pods to trigger HPA..."
PODS=$(kubectl -n crm get pods -l app=customer-service -o jsonpath='{.items[*].metadata.name}')
for round in 1 2; do
  for pod in ${PODS}; do
    kubectl -n crm exec "${pod}" -c customer-service -- \
      python3 -c "import urllib.request; urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:8001/simulate/cpu?seconds=8', method='POST'))" &
  done
  wait
done
sleep 15
kubectl -n crm get hpa
kubectl -n crm top pods 2>/dev/null || true
echo -e "\n[NOTE] HPA scales customer-service automatically between 2 and 5 replicas when CPU > 60%."
