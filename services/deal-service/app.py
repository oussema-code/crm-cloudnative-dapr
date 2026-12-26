import logging
import math
import os
import socket
import threading
import time
import uuid
from typing import Literal

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

SERVICE_NAME = "deal-service"
APP_VERSION = os.getenv("APP_VERSION", "v1")
DAPR_HTTP_PORT = os.getenv("DAPR_HTTP_PORT", "3500")
DAPR_URL = f"http://127.0.0.1:{DAPR_HTTP_PORT}"
STATE_STORE = os.getenv("DAPR_STATE_STORE", "crm-statestore")
PUBSUB_NAME = os.getenv("DAPR_PUBSUB_NAME", "crm-pubsub")
PUBSUB_TOPIC = os.getenv("DAPR_PUBSUB_TOPIC", "deal-events")
POD_NAME = os.getenv("HOSTNAME", socket.gethostname())
INDEX_KEY = "crm:deals:index"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger(SERVICE_NAME)

app = FastAPI(title="CRM Deal Service", version=APP_VERSION)

HTTP_REQUESTS = Counter(
    "crm_http_requests_total",
    "Total HTTP requests",
    ["service", "method", "path", "status", "version"],
)
HTTP_LATENCY = Histogram(
    "crm_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
DAPR_CALLS = Counter(
    "crm_dapr_calls_total",
    "Total Dapr building-block calls",
    ["service", "target", "mode", "status"],
)
DAPR_LATENCY = Histogram(
    "crm_dapr_call_duration_seconds",
    "Dapr inter-microservice call latency in seconds",
    ["service", "target", "mode"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
DEALS_CREATED = Counter(
    "crm_deals_created_total",
    "Total CRM deals created",
    ["mode", "version"],
)
SERVICE_INFO = Gauge(
    "crm_service_info",
    "Service metadata",
    ["service", "version", "pod"],
)
SERVICE_INFO.labels(service=SERVICE_NAME, version=APP_VERSION, pod=POD_NAME).set(1)


class DealCreate(BaseModel):
    customer_id: str = Field(..., min_length=1)
    title: str = Field(..., min_length=1, max_length=140)
    amount: float = Field(..., gt=0)
    stage: str = Field(default="QUALIFIED", max_length=40)
    comm_mode: Literal["async", "sync"] = Field(
        default="async",
        description="async = Dapr Pub/Sub (RabbitMQ), sync = Dapr Service Invocation to notification-service",
    )


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    path = request.url.path
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    if path not in ("/metrics", "/healthz", "/readyz"):
        norm_path = "/deals/{id}" if path.startswith("/deals/") else path
        HTTP_REQUESTS.labels(
            service=SERVICE_NAME,
            method=request.method,
            path=norm_path,
            status=str(response.status_code),
            version=APP_VERSION,
        ).inc()
        HTTP_LATENCY.labels(service=SERVICE_NAME, method=request.method, path=norm_path).observe(elapsed)
    return response


async def dapr_get_state(key: str):
    async with httpx.AsyncClient(timeout=5.0) as client:
        r = await client.get(f"{DAPR_URL}/v1.0/state/{STATE_STORE}/{key}")
        DAPR_CALLS.labels(service=SERVICE_NAME, target=STATE_STORE, mode="state", status=str(r.status_code)).inc()
        if r.status_code == 204 or not r.text:
            return None
        r.raise_for_status()
        return r.json()


async def dapr_save_state(items: list[dict]):
    async with httpx.AsyncClient(timeout=5.0) as client:
        r = await client.post(f"{DAPR_URL}/v1.0/state/{STATE_STORE}", json=items)
        DAPR_CALLS.labels(service=SERVICE_NAME, target=STATE_STORE, mode="state", status=str(r.status_code)).inc()
        r.raise_for_status()


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "service": SERVICE_NAME, "version": APP_VERSION, "pod": POD_NAME}


@app.get("/readyz")
async def readyz():
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            r = await client.get(f"{DAPR_URL}/v1.0/healthz")
            if r.status_code in (200, 204):
                return {"status": "ready", "dapr": "connected", "version": APP_VERSION}
    except Exception as exc:
        logger.warning("Dapr sidecar not ready: %s", exc)
    raise HTTPException(status_code=503, detail="Dapr sidecar not ready")


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/version")
async def version():
    return {"service": SERVICE_NAME, "version": APP_VERSION, "pod": POD_NAME}


@app.post("/deals", status_code=201)
async def create_deal(payload: DealCreate):
    t0 = time.perf_counter()

    # 1. SYNCHRONOUS LINK via Dapr Service Invocation -> customer-service
    # Demonstrates why synchronous links require the target microservice to be alive.
    sync_start = time.perf_counter()
    try:
        async with httpx.AsyncClient(timeout=6.0) as client:
            cust_resp = await client.get(
                f"{DAPR_URL}/v1.0/invoke/customer-service/method/customers/{payload.customer_id}"
            )
        sync_elapsed = time.perf_counter() - sync_start
        DAPR_CALLS.labels(
            service=SERVICE_NAME, target="customer-service", mode="sync", status=str(cust_resp.status_code)
        ).inc()
        DAPR_LATENCY.labels(service=SERVICE_NAME, target="customer-service", mode="sync").observe(sync_elapsed)
    except Exception as exc:
        DAPR_CALLS.labels(service=SERVICE_NAME, target="customer-service", mode="sync", status="error").inc()
        raise HTTPException(
            status_code=503,
            detail=f"[SYNC FAILURE] customer-service unreachable via Dapr service invocation: {exc}",
        )

    if cust_resp.status_code == 404:
        raise HTTPException(status_code=404, detail=f"Customer '{payload.customer_id}' does not exist")
    if cust_resp.status_code >= 500:
        raise HTTPException(
            status_code=503,
            detail=f"[SYNC CASCADING FAILURE] customer-service returned HTTP {cust_resp.status_code}",
        )

    customer = cust_resp.json()
    deal_id = f"deal-{uuid.uuid4().hex[:8]}"
    record = {
        "id": deal_id,
        "customer_id": payload.customer_id,
        "customer_name": customer.get("name", "Unknown"),
        "title": payload.title,
        "amount": payload.amount,
        "stage": payload.stage,
        "comm_mode": payload.comm_mode,
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "created_by_version": APP_VERSION,
        "served_by_pod": POD_NAME,
    }

    event_payload = {
        "event_type": "deal.created",
        "deal_id": deal_id,
        "customer_id": payload.customer_id,
        "customer_name": record["customer_name"],
        "title": payload.title,
        "amount": payload.amount,
        "comm_mode": payload.comm_mode,
        "published_at": record["created_at"],
    }

    # 2. NOTIFICATION LINK: Compare SYNCHRONOUS vs ASYNCHRONOUS (Dapr Pub/Sub -> RabbitMQ)
    notif_start = time.perf_counter()
    if payload.comm_mode == "sync":
        # Tightly coupled: if notification-service is down or slow, deal creation fails/blocks!
        try:
            async with httpx.AsyncClient(timeout=4.0) as client:
                nresp = await client.post(
                    f"{DAPR_URL}/v1.0/invoke/notification-service/method/notify-sync",
                    json=event_payload,
                )
            notif_elapsed = time.perf_counter() - notif_start
            DAPR_CALLS.labels(
                service=SERVICE_NAME, target="notification-service", mode="sync", status=str(nresp.status_code)
            ).inc()
            DAPR_LATENCY.labels(service=SERVICE_NAME, target="notification-service", mode="sync").observe(notif_elapsed)
            if nresp.status_code >= 500:
                raise HTTPException(
                    status_code=503,
                    detail=(
                        f"[SYNC CASCADING FAILURE] notification-service unavailable (HTTP {nresp.status_code}). "
                        "Deal creation aborted because of synchronous coupling!"
                    ),
                )
            record["notification_status"] = "delivered-synchronously"
        except HTTPException:
            raise
        except Exception as exc:
            DAPR_CALLS.labels(service=SERVICE_NAME, target="notification-service", mode="sync", status="error").inc()
            raise HTTPException(
                status_code=503,
                detail=(
                    f"[SYNC CASCADING FAILURE] notification-service unreachable ({exc}). "
                    "In synchronous mode, a downstream outage breaks deal creation!"
                ),
            )
    else:
        # Decoupled cloud-native pattern: publish to Dapr Pub/Sub (RabbitMQ)
        # Even if notification-service is stopped, message is safely queued in RabbitMQ!
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                presp = await client.post(
                    f"{DAPR_URL}/v1.0/publish/{PUBSUB_NAME}/{PUBSUB_TOPIC}",
                    json=event_payload,
                )
            notif_elapsed = time.perf_counter() - notif_start
            DAPR_CALLS.labels(
                service=SERVICE_NAME, target=f"{PUBSUB_NAME}/{PUBSUB_TOPIC}", mode="async", status=str(presp.status_code)
            ).inc()
            DAPR_LATENCY.labels(
                service=SERVICE_NAME, target=f"{PUBSUB_NAME}/{PUBSUB_TOPIC}", mode="async"
            ).observe(notif_elapsed)
            presp.raise_for_status()
            record["notification_status"] = "queued-asynchronously-via-dapr-rabbitmq"
        except Exception as exc:
            DAPR_CALLS.labels(
                service=SERVICE_NAME, target=f"{PUBSUB_NAME}/{PUBSUB_TOPIC}", mode="async", status="error"
            ).inc()
            raise HTTPException(status_code=503, detail=f"Dapr Pub/Sub publish failed: {exc}")

    # Persist deal in Dapr State Store (Redis)
    try:
        ids = await dapr_get_state(INDEX_KEY) or []
        if deal_id not in ids:
            ids.append(deal_id)
        await dapr_save_state(
            [
                {"key": f"crm:deal:{deal_id}", "value": record},
                {"key": INDEX_KEY, "value": ids},
            ]
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Failed to persist deal: {exc}")

    DEALS_CREATED.labels(mode=payload.comm_mode, version=APP_VERSION).inc()
    record["total_latency_ms"] = round((time.perf_counter() - t0) * 1000, 2)
    record["customer_sync_ms"] = round(sync_elapsed * 1000, 2)
    record["notification_step_ms"] = round(notif_elapsed * 1000, 2)
    if APP_VERSION.startswith("v2"):
        record["priority"] = "HIGH" if payload.amount >= 10000 else "NORMAL"
    logger.info(
        "Created deal id=%s mode=%s total_ms=%.2f",
        deal_id,
        payload.comm_mode,
        record["total_latency_ms"],
    )
    return record


@app.get("/deals")
async def list_deals():
    try:
        ids = await dapr_get_state(INDEX_KEY) or []
        deals = []
        for did in ids:
            item = await dapr_get_state(f"crm:deal:{did}")
            if item:
                deals.append(item)
        return {"count": len(deals), "version": APP_VERSION, "pod": POD_NAME, "deals": deals}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"State store unavailable: {exc}")


@app.post("/simulate/cpu")
async def burn_cpu(seconds: float = 4.0):
    duration = max(0.5, min(seconds, 15.0))
    end = time.time() + duration
    acc = 0.0
    while time.time() < end:
        acc += math.sqrt(98765.4321)
    return {"service": SERVICE_NAME, "pod": POD_NAME, "burned_seconds": duration, "checksum": round(acc, 2)}


@app.post("/simulate/crash")
async def simulate_crash():
    logger.critical("Crash injected on %s (%s)!", SERVICE_NAME, POD_NAME)

    def _kill():
        time.sleep(0.15)
        os._exit(1)

    threading.Thread(target=_kill, daemon=True).start()
    return {"status": "crashing", "service": SERVICE_NAME, "pod": POD_NAME}
