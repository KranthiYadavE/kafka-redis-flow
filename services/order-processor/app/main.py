import socket
from contextlib import asynccontextmanager

from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from app.config import get_env, get_env_bool, get_env_int
from app.consumer import OrderConsumer
from app.logging_config import setup_logging
from app.metrics import SERVICE_HEALTH, SERVICE_INFO
from app.producer import OrderProducer

logger = setup_logging("api")

producer: OrderProducer | None = None
consumer: OrderConsumer | None = None
SERVICE_MODE = get_env("SERVICE_MODE", "api")


class BurstRequest(BaseModel):
    count: int = Field(default=10000, ge=1, le=50000, description="Number of orders to inject")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer, consumer
    instance_id = get_env("INSTANCE_ID", socket.gethostname())
    SERVICE_INFO.info(
        {
            "service_mode": SERVICE_MODE,
            "instance_id": instance_id,
            "max_concurrent_orders": str(get_env_int("MAX_CONCURRENT_ORDERS", 100)),
        }
    )
    logger.info(
        "Starting service",
        extra={"event": "service_start", "service_mode": SERVICE_MODE, "instance_id": instance_id},
    )

    consumer = OrderConsumer()
    consumer.start()

    if SERVICE_MODE == "api":
        producer = OrderProducer()
        producer.start()

    SERVICE_HEALTH.labels(component="api").set(1)
    yield

    logger.info("Shutting down service", extra={"event": "service_stop"})
    if producer:
        producer.stop()
    if consumer:
        consumer.stop()
    SERVICE_HEALTH.labels(component="api").set(0)


app = FastAPI(
    title="Order Processor",
    description="10k burst vs 100 concurrent slots — Kafka buffers, Prometheus alerts, pods scale",
    lifespan=lifespan,
)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "order-processor",
        "mode": SERVICE_MODE,
    }


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/capacity")
def capacity():
    """Shows the real-life limit: this pod can only run N orders at once."""
    if not consumer:
        raise HTTPException(status_code=503, detail="Consumer not ready")
    snap = consumer.capacity_snapshot()
    snap["explanation"] = (
        f"This pod handles max {snap['max_concurrent_orders']} orders concurrently. "
        "Extra messages wait in Kafka (lag). Add worker pods to drain faster."
    )
    return snap


@app.post("/load/burst")
def load_burst(body: BurstRequest, background_tasks: BackgroundTasks):
    """
    **The learning scenario:** inject 10,000 transactions at once.
    Each pod processes only 100 concurrently → Kafka lag grows → alerts fire → workers scale.
    """
    if SERVICE_MODE != "api":
        raise HTTPException(status_code=403, detail="Burst load only available on API service")
    if not producer:
        raise HTTPException(status_code=503, detail="Producer not ready")

    active_producer = producer

    def run_burst():
        result = active_producer.publish_burst(body.count)
        logger.warning(
            "Burst load complete",
            extra={"event": "burst_complete", **result},
        )

    background_tasks.add_task(run_burst)
    return {
        "status": "burst_started",
        "count": body.count,
        "message": (
            f"Publishing {body.count} orders to Kafka. "
            f"Each worker pod processes max {get_env_int('MAX_CONCURRENT_ORDERS', 100)} at a time. "
            "Watch Grafana: lag ↑, capacity ↑, autoscaler adds pods."
        ),
        "watch": {
            "grafana": "http://localhost:3000/d/kafka-redis-flow",
            "prometheus_alerts": "http://localhost:9090/alerts",
            "capacity": "http://localhost:8000/capacity",
        },
    }


@app.get("/orders/recent")
def recent_orders(limit: int = 10):
    if not consumer:
        raise HTTPException(status_code=503, detail="Consumer not ready")
    return {"orders": consumer.get_recent_orders(limit=min(limit, 50))}


@app.get("/orders/stats")
def order_stats():
    if not consumer:
        raise HTTPException(status_code=503, detail="Consumer not ready")
    return consumer.get_stats()


@app.post("/simulate/error")
def simulate_error():
    SERVICE_HEALTH.labels(component="simulated_failure").set(0)
    logger.error(
        "Simulated production error",
        extra={"event": "simulated_error", "severity": "critical"},
    )
    return {"message": "Error simulated — check Alertmanager"}


@app.post("/simulate/recover")
def simulate_recover():
    SERVICE_HEALTH.labels(component="simulated_failure").set(1)
    logger.info("Simulated error recovered", extra={"event": "simulated_recovery"})
    return {"message": "Recovery simulated"}
