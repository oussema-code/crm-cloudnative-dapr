import asyncio
import logging
import os
import socket
import threading
import time
import uuid

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

SERVICE_NAME = "notification-service"
APP_VERSION = os.getenv("APP_VERSION", "v1")
DAPR_HTTP_PORT = os.getenv("DAPR_HTTP_PORT", "3500")
DAPR_URL = f"http://127.0.0.1:{DAPR_HTTP_PORT}"
STATE_STORE = os.getenv("DAPR_STATE_STORE", "crm-statestore")
PUBSUB_NAME = os.getenv("DAPR_PUBSUB_NAME", "crm-pubsub")
PUBSUB_TOPIC = os.getenv("DAPR_PUBSUB_TOPIC", "deal-events")
POD_NAME = os.getenv("HOSTNAME", socket.gethostname())
INDEX_KEY = "crm:notifications:index"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger(SERVICE_NAME)

app = FastAPI(title="CRM Notification Service", version=APP_VERSION)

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
NOTIFICATIONS_DELIVERED = Counter(
    "crm_notifications_delivered_total",
    "Total CRM notifications processed",
    ["mode", "version"],
)
SERVICE_INFO = Gauge(
    "crm_service_info",
    "Service metadata",
    ["service", "version", "pod"],
)
SERVICE_INFO.labels(service=SERVICE_NAME, version=APP_VERSION, pod=POD_NAME).set(1)

injected_latency_ms = 0


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    path = request.url.path
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    if path not in ("/metrics", "/healthz", "/readyz", "/dapr/subscribe"):
        HTTP_REQUESTS.labels(
            service=SERVICE_NAME,
            method=request.method,
            path=path,
            status=str(response.status_code),
            version=APP_VERSION,
        ).inc()
        HTTP_LATENCY.labels(service=SERVICE_NAME, method=request.method, path=path).observe(elapsed)
    return response


async def dapr_get_state(key: str):
    async with httpx.AsyncClient(timeout=5.0) as client:
        r = await client.get(f"{DAPR_URL}/v1.0/state/{STATE_STORE}/{key}")
        if r.status_code == 204 or not r.text:
            return None
        r.raise_for_status()
        return r.json()


async def dapr_save_state(items: list[dict]):
    async with httpx.AsyncClient(timeout=5.0) as client:
        r = await client.post(f"{DAPR_URL}/v1.0/state/{STATE_STORE}", json=items)
        r.raise_for_status()


async def persist_notification(event: dict, delivery_mode: str) -> dict:
    if injected_latency_ms > 0:
        await asyncio.sleep(injected_latency_ms / 1000.0)
    nid = f"notif-{uuid.uuid4().hex[:8]}"
    record = {
        "id": nid,
        "deal_id": event.get("deal_id"),
        "customer_name": event.get("customer_name"),
        "title": event.get("title"),
        "amount": event.get("amount"),
        "delivery_mode": delivery_mode,
        "published_at": event.get("published_at"),
        "delivered_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "handled_by_pod": POD_NAME,
        "handled_by_version": APP_VERSION,
        "message": f"[{delivery_mode.upper()}] New CRM deal '{event.get('title')}' (${event.get('amount')}) for {event.get('customer_name')}",
    }
    ids = await dapr_get_state(INDEX_KEY) or []
    ids.append(nid)
    ids = ids[-50:]  # Keep latest 50 notifications bounded for local memory
    await dapr_save_state(
        [
            {"key": f"crm:notif:{nid}", "value": record},
            {"key": INDEX_KEY, "value": ids},
        ]
    )
    NOTIFICATIONS_DELIVERED.labels(mode=delivery_mode, version=APP_VERSION).inc()
    logger.info("Delivered notification id=%s mode=%s deal=%s", nid, delivery_mode, record["deal_id"])
    return record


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


@app.get("/dapr/subscribe")
async def dapr_subscribe():
    """Programmatic Dapr Pub/Sub subscription (matches Admin_Dapr_SQS.pdf pattern)."""
    return [
        {
            "pubsubname": PUBSUB_NAME,
            "topic": PUBSUB_TOPIC,
            "route": "/events/deal-created",
        }
    ]


@app.post("/events/deal-created")
async def handle_deal_created_event(request: Request):
    """Asynchronous event handler invoked by Dapr sidecar from RabbitMQ."""
    body = await request.json()
    # Dapr wraps payloads in CloudEvents envelope (`data`)
    event = body.get("data", body) if isinstance(body, dict) else {}
    record = await persist_notification(event, delivery_mode="async-pubsub")
    return {"status": "SUCCESS", "notification": record}


@app.post("/notify-sync")
async def handle_sync_notification(request: Request):
    """Synchronous endpoint invoked via Dapr Service Invocation (for sync vs async demo)."""
    event = await request.json()
    record = await persist_notification(event, delivery_mode="sync-invoke")
    return {"status": "DELIVERED", "notification": record}


@app.get("/notifications")
async def list_notifications():
    try:
        ids = await dapr_get_state(INDEX_KEY) or []
        items = []
        for nid in reversed(ids):
            val = await dapr_get_state(f"crm:notif:{nid}")
            if val:
                items.append(val)
        return {"count": len(items), "version": APP_VERSION, "pod": POD_NAME, "notifications": items}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"State store unavailable: {exc}")


@app.post("/simulate/latency")
async def set_latency(ms: int = 0):
    global injected_latency_ms
    injected_latency_ms = max(0, min(ms, 15000))
    logger.warning("Injected latency=%dms on %s", injected_latency_ms, POD_NAME)
    return {"service": SERVICE_NAME, "pod": POD_NAME, "injected_latency_ms": injected_latency_ms}


@app.post("/simulate/crash")
async def simulate_crash():
    logger.critical("Crash injected on %s (%s)!", SERVICE_NAME, POD_NAME)

    def _kill():
        time.sleep(0.15)
        os._exit(1)

    threading.Thread(target=_kill, daemon=True).start()
    return {"status": "crashing", "service": SERVICE_NAME, "pod": POD_NAME}
