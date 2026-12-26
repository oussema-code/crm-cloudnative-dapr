#!/usr/bin/env bash
set -euo pipefail

CTX="kind-crm-cloudnative"
BASE_URL="http://localhost:18080"

banner() { echo -e "\n\033[1;34m=== $1 ===\033[0m"; }

kubectl config use-context "${CTX}" >/dev/null

banner "1. Inspecting Running Microservices & Dapr Sidecars (2/2 Containers per Pod)"
kubectl -n crm get pods -l tier=microservice -o wide

banner "2. Checking Live Microservice Health via CRM Gateway (Dapr Service Invocation)"
curl -sf "${BASE_URL}/api/status" | python3 -m json.tool

banner "3. Creating CRM Customers (Gateway -> Dapr Invoke -> customer-service -> Dapr State -> Redis)"
CUST_RESP=$(curl -sf -X POST "${BASE_URL}/api/customers" \
  -H "Content-Type: application/json" \
  -d '{"name":"Oussema Ben Ameur","email":"oussema@enit.tn","company":"ENIT Cloud Lab","segment":"Enterprise"}')
echo "${CUST_RESP}" | python3 -m json.tool
CUST_ID=$(echo "${CUST_RESP}" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")

curl -sf -X POST "${BASE_URL}/api/customers" \
  -H "Content-Type: application/json" \
  -d '{"name":"Salma Mansouri","email":"salma@startup.tn","company":"DataFlow TN","segment":"SMB"}' >/dev/null

banner "4. Creating a Deal (Sync Customer Check + Async Dapr Pub/Sub Notification via RabbitMQ)"
curl -sf -X POST "${BASE_URL}/api/deals" \
  -H "Content-Type: application/json" \
  -d "{\"customer_id\":\"${CUST_ID}\",\"title\":\"Kubernetes & Dapr Consulting\",\"amount\":25000,\"comm_mode\":\"async\"}" \
  | python3 -m json.tool

sleep 2
banner "5. Verifying Notification Delivered Asynchronously by notification-service"
curl -sf "${BASE_URL}/api/notifications" | python3 -m json.tool

banner "6. Checking RGPD Email Masking in customer-service Logs"
kubectl -n crm logs -l app=customer-service -c customer-service --tail=5
