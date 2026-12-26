#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER_NAME="crm-cloudnative"
CTX="kind-${CLUSTER_NAME}"

banner() { echo -e "\n\033[1;36m=== $1 ===\033[0m"; }

banner "1. Host Machine Capacity Check (OSI Planification)"
echo "CPUs: $(nproc)"
free -h
echo "Quota planned for namespace 'crm': requests 4 CPU / 4Gi RAM, limits 8 CPU / 8Gi RAM."

banner "2. Creating Kind Cluster '${CLUSTER_NAME}' (sized to host capacity)"
INOTIFY_MAX=$(sysctl -n fs.inotify.max_user_instances 2>/dev/null || echo 512)
if [ "${INOTIFY_MAX}" -lt 256 ] && ! kind get clusters | grep -qx "${CLUSTER_NAME}"; then
  echo -e "\033[1;33m[WARNING] Host fs.inotify.max_user_instances=${INOTIFY_MAX} (Kind recommends >= 512 when multiple clusters run).\033[0m"
  echo "If cluster creation fails with 'Too many open files', run once:"
  echo "  sudo sysctl -w fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288"
fi
if kind get clusters | grep -qx "${CLUSTER_NAME}"; then
  echo "Kind cluster '${CLUSTER_NAME}' already exists — reusing it."
else
  kind create cluster --config "${ROOT_DIR}/kind/cluster-config.yaml" --wait 120s
fi
kubectl config use-context "${CTX}"

banner "3. Installing Kubernetes Metrics Server (for kubectl top & HPA)"
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
kubectl -n kube-system patch deployment metrics-server --type='json' -p='[
  {"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}
]' || true

banner "4. Installing Dapr Control Plane via Helm (mTLS enabled)"
helm repo add dapr https://dapr.github.io/helm-charts/ >/dev/null 2>&1 || true
helm repo update dapr >/dev/null
helm upgrade --install dapr dapr/dapr \
  --version 1.14.4 \
  --namespace dapr-system \
  --create-namespace \
  --set global.mtls.enabled=true \
  --set global.actors.enabled=false \
  --set global.scheduler.enabled=false \
  --wait --timeout 5m

banner "5. Building CRM Microservice Docker Images (v1 & v2) & Loading into Kind"
declare -A SVC_IMAGES=(
  ["customer-service"]="crm-customer-service"
  ["deal-service"]="crm-deal-service"
  ["notification-service"]="crm-notification-service"
  ["crm-gateway"]="crm-gateway"
)

for dir in "${!SVC_IMAGES[@]}"; do
  img="${SVC_IMAGES[$dir]}"
  echo "Building ${img}:v1 and ${img}:v2 ..."
  docker build -t "${img}:v1" "${ROOT_DIR}/services/${dir}"
  docker tag "${img}:v1" "${img}:v2"
  kind load docker-image "${img}:v1" "${img}:v2" --name "${CLUSTER_NAME}"
done

banner "6. Applying Namespaces, OSI Security, Quotas & Infrastructure (Redis + RabbitMQ)"
kubectl apply -f "${ROOT_DIR}/k8s/namespaces/namespaces.yaml"
kubectl apply -f "${ROOT_DIR}/k8s/security/"
kubectl apply -f "${ROOT_DIR}/k8s/infra/"

echo "Waiting for Redis and RabbitMQ to become Ready..."
kubectl -n crm rollout status deployment/redis --timeout=180s
kubectl -n crm rollout status deployment/rabbitmq --timeout=240s

banner "7. Deploying Supervision & Observability Stack (Zipkin, Prometheus, Grafana)"
kubectl apply -f "${ROOT_DIR}/k8s/monitoring/"
kubectl -n monitoring rollout status deployment/zipkin --timeout=180s
kubectl -n monitoring rollout status deployment/prometheus --timeout=180s
kubectl -n monitoring rollout status deployment/grafana --timeout=180s

banner "8. Applying Dapr Configuration, Components (RabbitMQ Pub/Sub + Redis State) & Resiliency"
kubectl apply -f "${ROOT_DIR}/k8s/dapr/configuration.yaml"
kubectl apply -f "${ROOT_DIR}/k8s/dapr/pubsub-rabbitmq.yaml"
kubectl apply -f "${ROOT_DIR}/k8s/dapr/statestore-redis.yaml"
kubectl apply -f "${ROOT_DIR}/k8s/dapr/resiliency.yaml"

banner "9. Deploying CRM Microservices with Dapr Sidecars"
kubectl apply -f "${ROOT_DIR}/k8s/crm/"

for dep in customer-service deal-service notification-service crm-gateway; do
  echo "Waiting for deployment/${dep} (app + daprd sidecar)..."
  kubectl -n crm rollout status "deployment/${dep}" --timeout=240s
done

banner "10. Cluster Ready — Live Access URLs"
kubectl -n crm get pods -o wide
echo ""
echo "  CRM Web UI & API Gateway : http://localhost:18080"
echo "  Grafana Dashboard        : http://localhost:13000  (admin / admin)"
echo "  Prometheus & Alerts      : http://localhost:19090"
echo "  RabbitMQ Management UI   : http://localhost:15672  (crmadmin / crm-rabbit-secret-2026)"
echo "  Zipkin Distributed Trace : http://localhost:19411"
