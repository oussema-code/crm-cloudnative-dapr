#!/usr/bin/env bash
set -euo pipefail

CTX="kind-crm-cloudnative"
PROM_URL="http://localhost:19090"

banner() { echo -e "\n\033[1;36m=== $1 ===\033[0m"; }

kubectl config use-context "${CTX}" >/dev/null

banner "OSI PILLAR 1 — MAINTENANCE (Lifecycle, Versions, Probes, Rollout History)"
kubectl -n crm get deployments -o custom-columns=NAME:.metadata.name,READY:.status.readyReplicas,DESIRED:.spec.replicas,IMAGE:.spec.template.spec.containers[0].image
kubectl -n crm rollout history deployment/customer-service

banner "OSI PILLAR 2 — EXPLOITATION (Daily Operations, Dapr Runtime, Persistent Storage)"
kubectl -n crm get svc,pvc
echo ""
kubectl -n crm get components,configurations,resiliencies

banner "OSI PILLAR 3 — PLANIFICATION (Capacity Quotas, LimitRanges, HPA, PDB)"
kubectl -n crm get resourcequota,limitrange,hpa,pdb
echo ""
kubectl top nodes 2>/dev/null || true

banner "OSI PILLAR 4 — SÉCURITÉ (RBAC, Secrets, NetworkPolicy, Non-Root, Dapr mTLS, RGPD)"
echo "1) Least-Privilege RBAC check (crm-auditor-sa):"
printf "   Can GET pods?    -> "; kubectl auth can-i get pods -n crm --as=system:serviceaccount:crm:crm-auditor-sa || true
printf "   Can DELETE pods? -> "; kubectl auth can-i delete pods -n crm --as=system:serviceaccount:crm:crm-auditor-sa || true
printf "   Can READ secrets?-> "; kubectl auth can-i get secrets -n crm --as=system:serviceaccount:crm:crm-auditor-sa || true

echo -e "\n2) Kubernetes Secrets & NetworkPolicies:"
kubectl -n crm get secrets crm-infra-secrets
kubectl -n crm get networkpolicies

echo -e "\n3) Non-Root Container Enforcement (UID 1000):"
GW_POD=$(kubectl -n crm get pods -l app=crm-gateway,track=stable -o jsonpath='{.items[0].metadata.name}')
kubectl -n crm exec "${GW_POD}" -c crm-gateway -- id

echo -e "\n4) Dapr mTLS Verification:"
kubectl -n dapr-system get pods -l app=dapr-sentry
kubectl -n crm get configuration crm-dapr-config -o jsonpath='mTLS enabled: {.spec.mtls.enabled}{"\n"}'

echo -e "\n5) DevSecOps Image Vulnerability Scan (Trivy):"
if command -v trivy >/dev/null 2>&1; then
  trivy image --severity HIGH,CRITICAL --exit-code 0 crm-gateway:v1
else
  echo "   Trivy not installed locally; run 'trivy image crm-gateway:v1' or 'docker run aquasec/trivy image ...' in CI/CD."
fi

banner "OSI PILLAR 5 — SUPERVISION & MONITORING (Prometheus Targets, Alerts, Grafana, Zipkin)"
echo "Prometheus Active Scrape Targets:"
curl -sf "${PROM_URL}/api/v1/targets" | python3 -c "
import sys, json
targets = json.load(sys.stdin)['data']['activeTargets']
for t in targets:
    lbl = t['labels']
    print(f\"  job={lbl.get('job'):18s} | target={lbl.get('app', lbl.get('dapr_app_id', 'prom')):22s} | health={t['health']}\")
"

echo -e "\nConfigured Prometheus Supervision Alert Rules:"
curl -sf "${PROM_URL}/api/v1/rules" | python3 -c "
import sys, json
for g in json.load(sys.stdin)['data']['groups']:
    for r in g['rules']:
        print(f\"  [{r['state']:8s}] {r['name']} (type={r['labels'].get('supervision_type','?')}, severity={r['labels'].get('severity','?')})\")
"

echo -e "\nDashboards & Tools:"
echo "  - CRM Web UI   : http://localhost:18080"
echo "  - Grafana      : http://localhost:13000 (admin / admin)"
echo "  - Prometheus   : http://localhost:19090"
echo "  - RabbitMQ UI  : http://localhost:15672 (crmadmin / crm-rabbit-secret-2026)"
echo "  - Zipkin Trace : http://localhost:19411"
