import asyncio
import logging
import math
import os
import socket
import threading
import time
import uuid
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

SERVICE_NAME = "customer-service"
APP_VERSION = os.getenv("APP_VERSION", "v1")
DAPR_HTTP_PORT = os.getenv("DAPR_HTTP_PORT", "3500")
DAPR_URL = f"http://127.0.0.1:{DAPR_HTTP_PORT}"
STATE_STORE = os.getenv("DAPR_STATE_STORE", "crm-statestore")
POD_NAME = os.getenv("HOSTNAME", socket.gethostname())
INDEX_KEY = "crm:customers:index"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger(SERVICE_NAME)

app = FastAPI(title="CRM Customer Service", version=APP_VERSION)

HTTP_REQUESTS = Counter(
    "crm_http_requests_total",
    "Total HTTP requests",
    ["service", "method", "path", "status", "version"],
)
HTTP_LATENCY = Histogram(
    "crm_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
DAPR_CALLS = Counter(
    "crm_dapr_calls_total",
    "Total Dapr building-block calls",
    ["service", "target", "mode", "status"],
)
CUSTOMERS_CREATED = Counter(
    "crm_customers_created_total",
    "Total CRM customers created",
    ["version"],
)
SERVICE_INFO = Gauge(
    "crm_service_info",
    "Service metadata",
    ["service", "version", "pod"],
)
SERVICE_INFO.labels(service=SERVICE_NAME, version=APP_VERSION, pod=POD_NAME).set(1)

injected_latency_ms = 0


def mask_email(email: str) -> str:
    """RGPD-compliant PII masking for logs (Admin_Supervision.pdf)."""
    if "@" not in email:
        return "***"
    local, domain = email.split("@", 1)
    prefix = local[:2] if len(local) > 2 else local[:1]
    return f"{prefix}***@{domain}"


class CustomerCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    email: str = Field(..., min_length=3, max_length=160)
    company: str = Field(default="Independent", max_length=120)
    segment: str = Field(default="SMB", max_length=40)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    path = request.url.path
    if injected_latency_ms > 0 and path.startswith("/customers"):
        await asyncio.sleep(injected_latency_ms / 1000.0)
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    if path not in ("/metrics", "/healthz", "/readyz"):
        norm_path = "/customers/{id}" if path.startswith("/customers/") else path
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


def enrich_customer(cust: dict) -> dict:
    """Backward-compatible v2 enrichment (Admin_Rolling.pdf)."""
    enriched = dict(cust)
    enriched["served_by_version"] = APP_VERSION
    enriched["served_by_pod"] = POD_NAME
    if APP_VERSION.startswith("v2"):
        enriched["loyalty_tier"] = "VIP" if cust.get("segment", "").upper() == "ENTERPRISE" else "Standard"
        enriched["cloud_native_feature"] = "v2-enrichment-enabled"
    return enriched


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


@app.post("/customers", status_code=201)
async def create_customer(payload: CustomerCreate):
    cust_id = f"cust-{uuid.uuid4().hex[:8]}"
    record = {
        "id": cust_id,
        "name": payload.name,
        "email": payload.email,
        "company": payload.company,
        "segment": payload.segment,
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "created_by_version": APP_VERSION,
    }
    try:
        ids = await dapr_get_state(INDEX_KEY) or []
        if cust_id not in ids:
            ids.append(cust_id)
        await dapr_save_state(
            [
                {"key": f"crm:customer:{cust_id}", "value": record},
                {"key": INDEX_KEY, "value": ids},
            ]
        )
    except Exception as exc:
        logger.error("Failed to save customer via Dapr state store: %s", exc)
        raise HTTPException(status_code=503, detail=f"State store unavailable: {exc}")

    CUSTOMERS_CREATED.labels(version=APP_VERSION).inc()
    logger.info("Created customer id=%s email=%s company=%s", cust_id, mask_email(payload.email), payload.company)
    return enrich_customer(record)


@app.get("/customers")
async def list_customers():
    try:
        ids = await dapr_get_state(INDEX_KEY) or []
        customers = []
        for cid in ids:
            item = await dapr_get_state(f"crm:customer:{cid}")
            if item:
                customers.append(enrich_customer(item))
        return {
            "count": len(customers),
            "version": APP_VERSION,
            "pod": POD_NAME,
            "customers": customers,
        }
    except Exception as exc:
        logger.error("Failed to list customers: %s", exc)
        raise HTTPException(status_code=503, detail=f"State store unavailable: {exc}")


@app.get("/customers/{customer_id}")
async def get_customer(customer_id: str):
    try:
        item = await dapr_get_state(f"crm:customer:{customer_id}")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"State store unavailable: {exc}")
    if not item:
        raise HTTPException(status_code=404, detail=f"Customer '{customer_id}' not found")
    return enrich_customer(item)


@app.post("/simulate/latency")
async def set_latency(ms: int = 0):
    global injected_latency_ms
    injected_latency_ms = max(0, min(ms, 15000))
    logger.warning("Injected artificial latency=%dms on %s", injected_latency_ms, POD_NAME)
    return {"service": SERVICE_NAME, "pod": POD_NAME, "injected_latency_ms": injected_latency_ms}


@app.post("/simulate/cpu")
async def burn_cpu(seconds: float = 3.0):
    duration = max(0.5, min(seconds, 15.0))
    end = time.time() + duration
    acc = 0.0
    while time.time() < end:
        acc += math.sqrt(12345.6789)
    return {"service": SERVICE_NAME, "pod": POD_NAME, "burned_seconds": duration, "checksum": round(acc, 2)}


@app.post("/simulate/crash")
async def simulate_crash():
    logger.critical("Crash injected on %s (%s) for MTTR/self-healing demo!", SERVICE_NAME, POD_NAME)

    def _kill():
        time.sleep(0.15)
        os._exit(1)

    threading.Thread(target=_kill, daemon=True).start()
    return {"status": "crashing", "service": SERVICE_NAME, "pod": POD_NAME}
