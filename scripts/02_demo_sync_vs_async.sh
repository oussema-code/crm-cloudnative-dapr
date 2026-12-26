#!/usr/bin/env bash
set -euo pipefail

CTX="kind-crm-cloudnative"
BASE_URL="http://localhost:18080"
RMQ_API="http://localhost:15672/api"
RMQ_AUTH="crmadmin:crm-rabbit-secret-2026"

banner() { echo -e "\n\033[1;35m=== $1 ===\033[0m"; }
info()   { echo -e "\033[1;33m--> $1\033[0m"; }

kubectl config use-context "${CTX}" >/dev/null

# Ensure notification-service is running before starting
kubectl -n crm scale deployment/notification-service --replicas=1 >/dev/null
kubectl -n crm rollout status deployment/notification-service --timeout=120s >/dev/null

banner "ZOOM DAPR: Synchronous vs Asynchronous Inter-Microservice Communication"

# Create a customer for the demo
CUST_ID=$(curl -sf -X POST "${BASE_URL}/api/customers" \
  -H "Content-Type: application/json" \
  -d '{"name":"Karim Toumi","email":"karim@acme.tn","company":"Acme Cloud","segment":"Enterprise"}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
info "Created test customer: ${CUST_ID}"

banner "PART A — Baseline Healthy State (Both SYNC and ASYNC succeed)"
info "1) Creating Deal in SYNC mode (Dapr Service Invocation -> notification-service):"
curl -s -w "\nHTTP_STATUS=%{http_code} | TIME=%{time_total}s\n" \
  -X POST "${BASE_URL}/api/deals" -H "Content-Type: application/json" \
  -d "{\"customer_id\":\"${CUST_ID}\",\"title\":\"Sync Baseline Deal\",\"amount\":8000,\"comm_mode\":\"sync\"}"

info "2) Creating Deal in ASYNC mode (Dapr Pub/Sub -> RabbitMQ -> notification-service):"
curl -s -w "\nHTTP_STATUS=%{http_code} | TIME=%{time_total}s\n" \
  -X POST "${BASE_URL}/api/deals" -H "Content-Type: application/json" \
  -d "{\"customer_id\":\"${CUST_ID}\",\"title\":\"Async Baseline Deal\",\"amount\":9000,\"comm_mode\":\"async\"}"

banner "PART B — Problem #1: Downstream Slowness (Latency Propagation in SYNC vs ASYNC)"
NOTIF_POD=$(kubectl -n crm get pods -l app=notification-service -o jsonpath='{.items[0].metadata.name}')
info "Injecting 2000ms latency on notification-service (${NOTIF_POD})..."
kubectl -n crm exec "${NOTIF_POD}" -c notification-service -- \
  python3 -c "import urllib.request; urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:8003/simulate/latency?ms=2000', method='POST'))"

info "Deal in SYNC mode (user waits >2s — degraded QoE!):"
curl -s -o /dev/null -w "SYNC  -> HTTP=%{http_code} | Total Latency=%{time_total}s\n" \
  -X POST "${BASE_URL}/api/deals" -H "Content-Type: application/json" \
  -d "{\"customer_id\":\"${CUST_ID}\",\"title\":\"Sync Under Latency\",\"amount\":11000,\"comm_mode\":\"sync\"}"

info "Deal in ASYNC mode (returns immediately — QoE protected!):"
curl -s -o /dev/null -w "ASYNC -> HTTP=%{http_code} | Total Latency=%{time_total}s\n" \
  -X POST "${BASE_URL}/api/deals" -H "Content-Type: application/json" \
  -d "{\"customer_id\":\"${CUST_ID}\",\"title\":\"Async Under Latency\",\"amount\":11500,\"comm_mode\":\"async\"}"

# Reset latency
kubectl -n crm exec "${NOTIF_POD}" -c notification-service -- \
  python3 -c "import urllib.request; urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:8003/simulate/latency?ms=0', method='POST'))"

banner "PART C — Problem #2: Downstream Outage (Cascading Failure in SYNC vs Resilience in ASYNC)"
info "Stopping notification-service (kubectl scale --replicas=0)..."
kubectl -n crm scale deployment/notification-service --replicas=0
kubectl -n crm wait --for=delete pod -l app=notification-service --timeout=60s || true
sleep 2

info "1) Trying to create a Deal in SYNC mode while notification-service is DOWN:"
curl -s -w "\nSYNC RESULT -> HTTP_STATUS=%{http_code}\n" \
  -X POST "${BASE_URL}/api/deals" -H "Content-Type: application/json" \
  -d "{\"customer_id\":\"${CUST_ID}\",\"title\":\"Sync During Outage\",\"amount\":15000,\"comm_mode\":\"sync\"}"
echo -e "\n[OBSERVATION] SYNC failed with HTTP 503 — tight coupling caused cascading failure!"

info "2) Creating TWO Deals in ASYNC mode while notification-service is STILL DOWN:"
for i in 1 2; do
  curl -s -w "\nASYNC #${i} RESULT -> HTTP_STATUS=%{http_code} | TIME=%{time_total}s\n" \
    -X POST "${BASE_URL}/api/deals" -H "Content-Type: application/json" \
    -d "{\"customer_id\":\"${CUST_ID}\",\"title\":\"Async Buffered Deal #${i}\",\"amount\":$((20000 + i*1000)),\"comm_mode\":\"async\"}"
done

sleep 2
info "3) Inspecting RabbitMQ Durable Queue (messages safely waiting for consumer!):"
curl -sf -u "${RMQ_AUTH}" "${RMQ_API}/queues" | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    print(f\"  Queue: {q['name']} | durable={q['durable']} | messages_ready={q.get('messages_ready', 0)} | consumers={q.get('consumers', 0)}\")
"

banner "PART D — Recovery: Restarting notification-service & Verifying Zero Message Loss"
info "Starting notification-service (kubectl scale --replicas=1)..."
kubectl -n crm scale deployment/notification-service --replicas=1
kubectl -n crm rollout status deployment/notification-service --timeout=120s
sleep 6

info "Verifying queued messages were drained from RabbitMQ and delivered:"
curl -sf -u "${RMQ_AUTH}" "${RMQ_API}/queues" | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    print(f\"  Queue: {q['name']} | messages_ready={q.get('messages_ready', 0)} | consumers={q.get('consumers', 0)}\")
"

curl -sf "${BASE_URL}/api/notifications" | python3 -c "
import sys, json
data = json.load(sys.stdin)
print(f\"Total delivered notifications: {data['count']}\")
for n in data['notifications'][:5]:
    print(f\"  - [{n['delivery_mode']}] {n['title']} (published={n['published_at']} -> delivered={n['delivered_at']})\")
"

echo -e "\n\033[1;32mOpen Zipkin at http://localhost:19411 to visualize the Dapr sync vs. async trace graphs!\033[0m"
