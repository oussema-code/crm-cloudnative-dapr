# crm-cloudnative-dapr

A **cloud-native microservices CRM** deployed locally on **Kubernetes (Kind)** with **Dapr** for inter-microservice communication, **RabbitMQ** (durable Pub/Sub), **Redis** (state store), and a full supervision stack (**Prometheus, Grafana, Zipkin**). Everything runs locally on one machine within an explicit `ResourceQuota` and demonstrates the 5 OSI administration pillars (maintenance, exploitation, planification, sécurité, supervision), modern zero-downtime deployment strategies, synchronous vs. asynchronous communication trade-offs, and live **MTTF / MTBF / MTTR** reliability measurements.

Stack: Python (FastAPI), Docker, Kubernetes (Kind), Dapr (Helm, mTLS), RabbitMQ, Redis, Prometheus, Grafana, Zipkin, Trivy.

> **Context:** Course project for *Administration des Réseaux et des Services* (ENIT — Département TIC). Portfolio / academic reference implementation running 100% locally with no cloud account required.

## Live demo

Recorded directly from the running Kind cluster (`http://localhost:18080`, Grafana, RabbitMQ Management UI, Zipkin, and Prometheus):

![Cloud-Native CRM Live Walkthrough](docs/media/demo.gif)

## The problem

Moving a CRM from a monolith to cloud-native microservices solves independent scaling and deployment, but introduces real operational failure modes:

- **Synchronous coupling causes cascading failures.** When `deal-service` calls `notification-service` synchronously, a slow downstream degrades user-perceived latency (QoE) and a stopped downstream breaks deal creation outright.
- **Deployments and crashes must not take users offline.** Operators need zero-downtime rollouts, instant rollbacks, automatic self-healing, and hard capacity boundaries sized to the host machine.
- **Monitoring is not supervision.** Collecting raw CPU metrics is passive; supervision combines technical indicators, user experience (p95 latency), distributed traces, proactive alerting, and measurable reliability metrics (**MTTF, MTBF, MTTR**).

This project implements all of those mechanisms in a reproducible local Kind cluster and pairs them with runnable fault-injection and administration scripts.

## Architecture

Everything runs locally inside an isolated Kind cluster (`crm-cloudnative`) split across `crm`, `monitoring`, and `dapr-system` namespaces.

```mermaid
flowchart TB
    user((Operator / Browser)) -- ":18080" --> gw[crm-gateway + daprd<br/>Web UI · API Gateway · Reliability API]
    gw -- "Dapr Invoke (Sync, mTLS)" --> cust[customer-service + daprd<br/>CRUD · RGPD log masking]
    gw -- "Dapr Invoke (Sync, mTLS)" --> deal[deal-service + daprd<br/>Sync vs Async toggle]
    deal -- "Dapr Invoke (Sync)" --> cust
    deal -. "SYNC mode: Dapr Invoke" .-> notif[notification-service + daprd<br/>Subscriber & sync endpoint]
    deal == "ASYNC mode: Dapr Pub/Sub" ==> rmq[(RabbitMQ<br/>Durable queue: deal-events<br/>UI :15672)]
    rmq == "Deliver / Drain" ==> notif
    cust --- redis[(Redis<br/>Dapr State Store<br/>PVC 512Mi)]
    deal --- redis
    notif --- redis

    subgraph monitoring["Namespace: monitoring"]
        prom[Prometheus :19090<br/>15 targets · 4 alert rules]
        graf[Grafana :13000<br/>Technical · QoE · MTTF/MTBF/MTTR]
        zip[Zipkin :19411<br/>Dapr distributed traces]
    end

    prom -. "scrape /metrics + :9090" .-> gw
    prom -. "scrape" .-> cust
    prom -. "scrape" .-> deal
    prom -. "scrape" .-> notif
    graf --> prom
    gw -. "spans" .-> zip
    deal -. "spans" .-> zip
    notif -. "spans" .-> zip
```

| Service | Namespace | Replicas | Role |
|---|---|---|---|
| `crm-gateway` | `crm` | 2 (HPA 2–4) | Serves the dark-mode CRM Web UI, proxies CRM APIs via Dapr Service Invocation, exposes live MTTF/MTBF/MTTR Prometheus gauges. |
| `customer-service` | `crm` | 2 (HPA 2–5) | Customer CRUD backed by Dapr State Store (Redis). Masks emails in logs (RGPD). `v2` adds backward-compatible `loyalty_tier` enrichment. |
| `deal-service` | `crm` | 2 (HPA 2–5) | Deal CRUD. Validates customers synchronously via Dapr Invoke; sends notifications via **either** `sync` (Dapr Invoke) or `async` (Dapr Pub/Sub → RabbitMQ). |
| `notification-service` | `crm` | 1 (scalable) | Subscribes to `crm-pubsub` / `deal-events` (`/dapr/subscribe` + `/events/deal-created`) and exposes `/notify-sync` for side-by-side comparison. |
| `rabbitmq` | `crm` | 1 (PVC 1Gi) | Local durable AMQP broker for Dapr Pub/Sub (`durable=true`, `deletedWhenUnused=false`). Management UI on `:15672`. |
| `redis` | `crm` | 1 (PVC 512Mi) | Persistent Dapr State Store (`crm-statestore`) so CRM data survives pod crashes, restarts, and rollouts. |
| `prometheus` + `grafana` + `zipkin` | `monitoring` | 1 each | Scrapes all app pods and Dapr sidecars (`:9090`), evaluates 4 alert rules, renders the pre-provisioned supervision dashboard, and records Dapr spans. |

## Zoom on Dapr communication: Sync vs. Async

Dapr abstracts both communication styles behind the local sidecar (`http://127.0.0.1:3500/v1.0/...`) with automatic **mTLS**, **Resiliency** (timeouts, retries, circuit breakers in `k8s/dapr/resiliency.yaml`), and **Zipkin tracing**:

```mermaid
sequenceDiagram
    participant U as User / Gateway
    participant D as deal-service (+daprd)
    participant R as RabbitMQ (Dapr Pub/Sub)
    participant N as notification-service (+daprd)

    Note over U,N: SYNC mode — tight coupling (notification-service DOWN)
    U->>D: POST /deals (comm_mode="sync")
    D->>N: Dapr Invoke /notify-sync
    N--xD: Connection refused / HTTP 500
    D-->>U: HTTP 503 [SYNC CASCADING FAILURE]

    Note over U,N: ASYNC mode — decoupled & resilient (notification-service DOWN)
    U->>D: POST /deals (comm_mode="async")
    D->>R: Dapr Publish crm-pubsub/deal-events
    R-->>D: 204 Ack (durably queued)
    D-->>U: HTTP 201 Created (~90 ms)
    Note over N: notification-service restarts later
    R->>N: Drain queued deal-events (zero loss)
```

| Aspect | Synchronous (`Dapr Service Invocation`) | Asynchronous (`Dapr Pub/Sub` → RabbitMQ) |
|---|---|---|
| Endpoint | `POST /v1.0/invoke/notification-service/method/notify-sync` | `POST /v1.0/publish/crm-pubsub/deal-events` |
| Downstream slow (+2s latency) | Blocks caller (`2.08 s`), triggers `CRMHighLatencyQoE` alert | Returns immediately (`0.11 s`), QoE protected |
| Downstream stopped (`replicas=0`) | Cascading failure (`HTTP 503`), deal creation aborted | Succeeds (`HTTP 201`), buffered durably in RabbitMQ |
| Recovery | Lost requests unless client retries | Automatic drain on pod restart, **zero message loss** |
| Portability | Language-agnostic HTTP/gRPC with mTLS | Swap RabbitMQ ↔ AWS SQS via YAML only (`k8s/dapr/pubsub-aws-sqs.example.yaml`) |

## Administration model (5 OSI pillars)

| OSI Pillar | Implemented Kubernetes & Dapr Controls |
|---|---|
| **Maintenance** | Versioned images (`v1`/`v2`), backward-compatible schema changes, zero-downtime `RollingUpdate` (`maxUnavailable: 0, maxSurge: 1`), `kubectl rollout undo`, Canary and Blue-Green manifests. |
| **Exploitation** | Liveness (`/healthz`) and Dapr-aware readiness (`/readyz`) probes, `ConfigMap`, persistent `PV`/`PVC` for Redis and RabbitMQ, start/stop and replica scaling workflows. |
| **Planification** | `ResourceQuota` (`crm-capacity-quota`: 4 CPU / 4 GiB requests, 8 CPU / 8 GiB limits, max 35 pods) and `LimitRange` sized to host capacity, `HorizontalPodAutoscaler` (CPU > 60%), `PodDisruptionBudget` (`minAvailable: 1`). |
| **Sécurité** | Least-privilege RBAC (`crm-workload-sa` with zero K8s API roles; `crm-auditor-sa` read-only), `Kubernetes Secrets` referenced via Dapr `secretKeyRef`, `NetworkPolicy`, non-root containers (`UID 1000`), Dapr **mTLS** via Sentry, RGPD email masking in logs, Trivy image scan. |
| **Supervision** | Technical monitoring (pods, CPU/RAM, HTTP status, Dapr sidecar metrics) + User-Experience QoE (p95 latency) + 4 Prometheus alert rules + auto-provisioned Grafana dashboard + Zipkin traces + live **MTTF / MTBF / MTTR** tracking. |

## Quick start

Requirements: Docker, `kind`, `kubectl`, `helm`, `python3`, and ~4 GB free RAM. On Linux hosts running multiple Kind clusters, ensure `fs.inotify.max_user_instances >= 512` (`sudo sysctl -w fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288`).

```bash
make up               # Create Kind cluster, install Metrics Server + Dapr, build images, deploy full stack
make status           # Inspect pods, services, HPA, and ResourceQuota
make demo-crm         # 01: E2E CRM operations, Dapr sidecars (2/2), RGPD log masking
make demo-dapr        # 02: Zoom Dapr — Sync cascading failure vs Async RabbitMQ buffering
make demo-scale       # 03: Start/stop microservices, manual replicas, HPA load test
make demo-deploy      # 04: Rolling Update (v1->v2), Rollback, Canary, Blue-Green
make demo-reliability # 05: Live MTTF, MTBF, MTTR & Availability benchmark + Grafana push
make demo-osi         # 06: 5 OSI pillars, RBAC check, Trivy scan, Prometheus targets & alerts
make down             # Delete only the crm-cloudnative Kind cluster
```

### Live access URLs

| Service | URL | Credentials |
|---|---|---|
| **CRM Web UI & API Gateway** | `http://localhost:18080` | — |
| **Grafana Supervision Dashboard** | `http://localhost:13000` | `admin` / `admin` (anonymous Viewer enabled) |
| **Prometheus & Alert Rules** | `http://localhost:19090` | — |
| **RabbitMQ Management UI** | `http://localhost:15672` | `crmadmin` / `crm-rabbit-secret-2026` |
| **Zipkin Distributed Tracing** | `http://localhost:19411` | — |

## Demo scenarios

Real outputs captured live on the `crm-cloudnative` Kind cluster (16-core Linux host, 30 GiB RAM, namespace bounded by `crm-capacity-quota`).

### 1. End-to-end CRM flow & RGPD logging (`make demo-crm`)

All 4 microservices run `2/2` containers (`app` + `daprd` sidecar). Creating a customer masks PII in application logs (`sa***@startup.tn`) before writing state via Dapr to Redis:

```text
NAME                                    READY   STATUS    RESTARTS   AGE
crm-gateway-7b7b4448c6-2ffm7            2/2     Running   0          42s
customer-service-7647658f8-5kbdc        2/2     Running   0          42s
deal-service-6ff84b7485-9z7cm           2/2     Running   0          42s
notification-service-6f7fdcffdd-jkzqz   2/2     Running   0          41s

INFO [customer-service] Created customer id=cust-f0c2d57d email=sa***@startup.tn company=DataFlow TN
```

### 2. Zoom Dapr: Synchronous vs. Asynchronous links (`make demo-dapr`)

**Problem #1 — Downstream slowness (+2000 ms latency injected into `notification-service`):**

```text
SYNC  -> HTTP=201 | Total Latency=2.077213s   (user waits >2s, triggers CRMHighLatencyQoE alert)
ASYNC -> HTTP=201 | Total Latency=0.112227s   (returns immediately, QoE protected)
```

**Problem #2 — Downstream outage (`kubectl scale deployment/notification-service --replicas=0`):**

```text
SYNC RESULT -> HTTP_STATUS=503
{"detail":"[SYNC CASCADING FAILURE] notification-service unavailable (HTTP 500). Deal creation aborted because of synchronous coupling!"}

ASYNC #1 RESULT -> HTTP_STATUS=201 | TIME=0.086961s
ASYNC #2 RESULT -> HTTP_STATUS=201 | TIME=0.092987s
  Queue: notification-service-group-deal-events | durable=True | messages_ready=1 | consumers=0
```

**Recovery (`kubectl scale deployment/notification-service --replicas=1`):**

```text
Total delivered notifications: 7
  - [async-pubsub] Async Buffered Deal #2 (published=17:31:42Z -> delivered=17:31:49Z)
  - [async-pubsub] Async Buffered Deal #1 (published=17:31:42Z -> delivered=17:31:49Z)
```

### 3. Start/stop, replica management & HPA under host quota (`make demo-scale`)

```text
Name:            crm-capacity-quota
Resource         Used    Hard
--------         ----    ----
limits.cpu       4200m   8
limits.memory    3904Mi  8Gi
pods             9       35
requests.cpu     850m    4
requests.memory  1440Mi  4Gi

# Under CPU load on customer-service (/simulate/cpu):
customer-service-7647658f8-5kbdc   192m   77Mi
customer-service-7647658f8-dhsc5   243m   91Mi
```

### 4. Modern deployment strategies (`make demo-deploy`)

```text
STRATEGY 1 — Rolling Update (v1 -> v2) + Rollback:
  Zero-Downtime Probe Result: 18/18 HTTP 200 (failures=0)
  Served by version: v2 | loyalty_tier: VIP | cloud_native_feature: v2-enrichment-enabled
  Post-rollback gateway version: v1 - Cloud-Native CRM v1 (Baseline)

STRATEGY 2 — Canary Deployment (2 stable v1 + 1 canary v2):
  Canary traffic split: {'v1': 12, 'v2': 6}

STRATEGY 3 — Blue-Green Deployment (atomic Service selector switch):
  BLUE     -> {"service":"customer-service","version":"v1-blue"}
  CUTOVER  -> {"service":"customer-service","version":"v2-green"}
  ROLLBACK -> {"service":"customer-service","version":"v1-blue"}
```

### 5. Reliability metrics: MTTF, MTBF, MTTR & Availability (`make demo-reliability`)

Injects two hard pod failures on single-replica `customer-service` to measure real Kubernetes + Dapr self-healing recovery time, pushes the metrics to Prometheus & Grafana, then restores 2 replicas + PDB to prove high availability:

```text
--- Cycle 1/2 ---
Injecting hard failure on pod customer-service-7647658f8-l4l86 (TTF=15.29s)...
Kubernetes + Dapr self-healed! Service restored (TTR=7.29s)

--- Cycle 2/2 ---
Injecting hard failure on pod customer-service-7647658f8-qg8tf (TTF=15.88s)...
Kubernetes + Dapr self-healed! Service restored (TTR=5.72s)

{
  "target_service": "customer-service",
  "incidents_measured": 2,
  "mttf_seconds": 15.58,
  "mttr_seconds": 6.5,
  "mtbf_seconds": 22.09,
  "availability_percent": 70.55
}
```

### 6. Screenshots gallery

<details>
<summary>Expand static screenshots (CRM UI, Grafana Dashboard, RabbitMQ, Zipkin, Prometheus Alerts)</summary>

#### CRM Web UI & Live Reliability Metrics
![CRM Web UI](docs/media/crm-ui.png)

#### Grafana — Technical Supervision, QoE & MTTF / MTBF / MTTR
![Grafana Supervision Dashboard](docs/media/grafana-dashboard.png)

#### RabbitMQ Management UI — Durable Queue (`deal-events`)
![RabbitMQ Queue](docs/media/rabbitmq-queue.png)

#### Zipkin — Dapr Distributed Traces
![Zipkin Distributed Traces](docs/media/zipkin-traces.png)

#### Prometheus — Supervision Alert Rules
![Prometheus Alerts](docs/media/prometheus-alerts.png)

</details>

## Design decisions

**Why RabbitMQ + Redis instead of Redis alone.** RabbitMQ provides a durable AMQP queue with a built-in Management UI (`:15672`), making it visually obvious during a live demo that events remain buffered (`messages_ready > 0, consumers = 0`) while `notification-service` is stopped. Redis serves as the Dapr State Store so CRM entities survive pod restarts and rolling updates. Both are wired purely through Dapr YAML components—swapping RabbitMQ for AWS SQS (`k8s/dapr/pubsub-aws-sqs.example.yaml`) requires zero Python code changes.

**Why Dapr readiness is checked inside `/readyz`.** A container starts faster than its `daprd` sidecar. Checking `http://127.0.0.1:3500/v1.0/healthz` inside `/readyz` guarantees Kubernetes never routes live traffic to a pod before Dapr mTLS and components are ready, which is why the Rolling Update demo achieved `18/18` HTTP 200 with zero errors.

**Why atomic `kubectl patch` for Rolling Updates.** Running `set image` followed by `set env` creates two consecutive ReplicaSet revisions, complicating `kubectl rollout undo`. Patching image, `APP_VERSION`, and pod label in one strategic merge patch creates a single clean revision so `kubectl rollout undo` rolls both image and version metadata back atomically.

**Why Dapr Actors and Scheduler are disabled in Helm.** On a single-machine Kind lab, Dapr Placement (Actors) and Scheduler consume extra RAM and Linux `inotify` instances without being used by Service Invocation, Pub/Sub, State Store, Resiliency, or mTLS. Disabling them keeps the control plane lean (`dapr-operator`, `dapr-sentry`, `dapr-sidecar-injector`).

**Why Phase 1 of the reliability demo scales to 1 replica.** With 2 replicas + PDB, killing a single pod causes little or no user-visible outage. Scaling `customer-service` temporarily to 1 replica (and pinning HPA to `1..1` during Phase 1) creates a clean, reproducible outage so `TTR` accurately measures Kubernetes pod recreation + Dapr sidecar initialization (`~6.5 s`), before Phase 2 restores 2 replicas to contrast single-replica vs. HA behavior.

## Limitations

- **Kind default CNI (`kindnet`) does not enforce `NetworkPolicy`.** The manifests in `k8s/security/network-policies.yaml` are valid Kubernetes policies ready for Calico/Cilium clusters, but `kindnet` accepts them without packet-level enforcement.
- **Single-node default in `kind/cluster-config.yaml`.** Kept to 1 node by default so the cluster fits within standard Linux `fs.inotify.max_user_instances = 128` limits alongside other local containers; two worker nodes can be uncommented once `inotify` limits are raised.
- **Local plain Kubernetes `Secret`s.** Credentials are separated from code via `Secret` + Dapr `secretKeyRef`, but a production setup would back them with HashiCorp Vault, SOPS, or External Secrets Operator.
- **No external GitOps controller installed.** Deployments are driven deterministically by `kubectl` scripts; ArgoCD/FluxCD can reconcile the exact same `k8s/` directory without changes.

## Repository layout

```text
Makefile                              One-command setup, demos, status, and teardown
kind/cluster-config.yaml              Kind cluster definition & host port mappings
services/
  crm-gateway/                        FastAPI API Gateway + dark-mode Web UI + reliability gauges
  customer-service/                   Customer CRUD, Redis Dapr state, RGPD masking, v2 enrichment
  deal-service/                       Deal CRUD, sync customer validation, sync/async notification toggle
  notification-service/               Dapr Pub/Sub subscriber (/dapr/subscribe) + sync endpoint
k8s/
  namespaces/namespaces.yaml          crm and monitoring namespaces
  security/                           Secrets, least-privilege RBAC, ResourceQuota/LimitRange, NetworkPolicy
  infra/                              Redis (PVC 512Mi) and RabbitMQ Management (PVC 1Gi)
  dapr/                               Configuration (mTLS + Zipkin), Pub/Sub, State Store, Resiliency, SQS example
  crm/                                ConfigMap, Deployments (with Dapr & Prometheus annotations), Services, HPA, PDB
  deployments/                        Canary (crm-gateway-v2) and Blue-Green (customer-service) manifests
  monitoring/                         Prometheus (+ 4 alert rules), auto-provisioned Grafana dashboard, Zipkin
scripts/
  00_setup_cluster.sh                 End-to-end cluster, Metrics Server, Dapr, images, and stack setup
  01_demo_crm_operations.sh           E2E CRM operations, Dapr sidecars, RGPD log check
  02_demo_sync_vs_async.sh            Latency & outage comparison: Sync failure vs Async RabbitMQ buffering
  03_demo_start_stop_scaling.sh       Capacity quota, start/stop, manual replicas, HPA CPU load
  04_demo_deployments.sh              Zero-downtime Rolling Update, Rollback, Canary, Blue-Green
  05_demo_reliability_metrics.sh      Live MTTF, MTBF, MTTR & Availability benchmark + Grafana push
  06_demo_osi_security_supervision.sh 5 OSI pillars, RBAC test, non-root check, Trivy scan, Prometheus targets
  99_teardown.sh                      Safe teardown of crm-cloudnative cluster
docs/media/                           Live animated walkthrough (demo.gif) and UI screenshots
```
