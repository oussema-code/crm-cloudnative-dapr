import logging
import math
import os
import socket
import threading
import time
from pathlib import Path
from typing import Literal

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel

SERVICE_NAME = "crm-gateway"
APP_VERSION = os.getenv("APP_VERSION", "v1")
DAPR_HTTP_PORT = os.getenv("DAPR_HTTP_PORT", "3500")
DAPR_URL = f"http://127.0.0.1:{DAPR_HTTP_PORT}"
POD_NAME = os.getenv("HOSTNAME", socket.gethostname())
STATIC_INDEX = Path(__file__).parent / "static" / "index.html"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger(SERVICE_NAME)

app = FastAPI(title="Cloud-Native CRM Gateway", version=APP_VERSION)

HTTP_REQUESTS = Counter(
    "crm_http_requests_total",
    "Total HTTP requests",
    ["service", "method", "path", "status", "version"],
)
HTTP_LATENCY = Histogram(
    "crm_http_request_duration_seconds",
    "End-to-end HTTP request latency in seconds (User QoE)",
    ["service", "method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
SERVICE_INFO = Gauge(
    "crm_service_info",
    "Service metadata",
    ["service", "version", "pod"],
)
SERVICE_INFO.labels(service=SERVICE_NAME, version=APP_VERSION, pod=POD_NAME).set(1)

# Reliability metrics (MTTF, MTBF, MTTR, Availability) exposed to Prometheus & Grafana
RELIABILITY_MTTF = Gauge("crm_reliability_mttf_seconds", "Measured Mean Time To Failure (seconds)")
RELIABILITY_MTBF = Gauge("crm_reliability_mtbf_seconds", "Measured Mean Time Between Failures (seconds)")
RELIABILITY_MTTR = Gauge("crm_reliability_mttr_seconds", "Measured Mean Time To Repair (seconds)")
RELIABILITY_AVAILABILITY = Gauge("crm_reliability_availability_percent", "Calculated Availability percentage")

latest_reliability = {
    "mttf_seconds": 0.0,
    "mtbf_seconds": 0.0,
    "mttr_seconds": 0.0,
    "availability_percent": 100.0,
    "incidents_measured": 0,
    "target_service": "N/A",
    "updated_at": None,
}


class ReliabilityReport(BaseModel):
    mttf_seconds: float
    mtbf_seconds: float
    mttr_seconds: float
    availability_percent: float
    incidents_measured: int
    target_service: str = "customer-service"


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    path = request.url.path
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    if path not in ("/metrics", "/healthz", "/readyz"):
        norm_path = path
        if path.startswith("/api/customers/"):
            norm_path = "/api/customers/{id}"
        HTTP_REQUESTS.labels(
            service=SERVICE_NAME,
            method=request.method,
            path=norm_path,
            status=str(response.status_code),
            version=APP_VERSION,
        ).inc()
        HTTP_LATENCY.labels(service=SERVICE_NAME, method=request.method, path=norm_path).observe(elapsed)
    return response


async def invoke_dapr(app_id: str, method_name: str, http_method: str = "GET", payload=None, timeout: float = 8.0):
    url = f"{DAPR_URL}/v1.0/invoke/{app_id}/method/{method_name}"
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            if http_method == "GET":
                r = await client.get(url)
            else:
                r = await client.post(url, json=payload)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Dapr invocation to '{app_id}' failed: {exc}")

    if r.status_code >= 400:
        detail = r.text
        try:
            detail = r.json().get("detail", detail)
        except Exception:
            pass
        raise HTTPException(status_code=r.status_code, detail=detail)
    return r.json()


@app.get("/", response_class=HTMLResponse)
async def ui_home():
    return HTMLResponse(content=STATIC_INDEX.read_text(encoding="utf-8"))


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


@app.get("/api/info")
async def info():
    return {
        "service": SERVICE_NAME,
        "version": APP_VERSION,
        "pod": POD_NAME,
        "banner": "Cloud-Native CRM v2 (Enhanced)" if APP_VERSION.startswith("v2") else "Cloud-Native CRM v1 (Baseline)",
        "reliability": latest_reliability,
    }


@app.get("/api/status")
async def cluster_service_status():
    results = {}
    for target in ("customer-service", "deal-service", "notification-service"):
        t0 = time.perf_counter()
        try:
            data = await invoke_dapr(target, "healthz", "GET", timeout=2.5)
            results[target] = {
                "up": True,
                "version": data.get("version", "?"),
                "pod": data.get("pod", "?"),
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
            }
        except HTTPException as exc:
            results[target] = {
                "up": False,
                "error": str(exc.detail),
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
            }
    return {
        "gateway": {"version": APP_VERSION, "pod": POD_NAME},
        "services": results,
    }


@app.get("/api/customers")
async def list_customers():
    return await invoke_dapr("customer-service", "customers", "GET")


@app.post("/api/customers", status_code=201)
async def create_customer(request: Request):
    body = await request.json()
    return await invoke_dapr("customer-service", "customers", "POST", payload=body)


@app.get("/api/customers/{customer_id}")
async def get_customer(customer_id: str):
    return await invoke_dapr("customer-service", f"customers/{customer_id}", "GET")


@app.get("/api/deals")
async def list_deals():
    return await invoke_dapr("deal-service", "deals", "GET")


@app.post("/api/deals", status_code=201)
async def create_deal(request: Request):
    body = await request.json()
    return await invoke_dapr("deal-service", "deals", "POST", payload=body, timeout=10.0)


@app.get("/api/notifications")
async def list_notifications():
    return await invoke_dapr("notification-service", "notifications", "GET", timeout=3.0)


@app.post("/api/reliability/report")
async def report_reliability(report: ReliabilityReport):
    latest_reliability.update(report.model_dump())
    latest_reliability["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    RELIABILITY_MTTF.set(report.mttf_seconds)
    RELIABILITY_MTBF.set(report.mtbf_seconds)
    RELIABILITY_MTTR.set(report.mttr_seconds)
    RELIABILITY_AVAILABILITY.set(report.availability_percent)
    return {"status": "recorded", "reliability": latest_reliability}


@app.get("/api/reliability")
async def get_reliability():
    return latest_reliability


@app.post("/simulate/cpu")
async def burn_cpu(seconds: float = 3.0):
    duration = max(0.5, min(seconds, 15.0))
    end = time.time() + duration
    acc = 0.0
    while time.time() < end:
        acc += math.sqrt(54321.1234)
    return {"service": SERVICE_NAME, "pod": POD_NAME, "burned_seconds": duration, "checksum": round(acc, 2)}


@app.post("/simulate/crash")
async def simulate_crash():
    def _kill():
        time.sleep(0.15)
        os._exit(1)

    threading.Thread(target=_kill, daemon=True).start()
    return {"status": "crashing", "service": SERVICE_NAME, "pod": POD_NAME}
