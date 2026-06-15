import json
import random
import threading
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.config import get_env, get_env_bool, get_env_float
from app.logging_config import setup_logging
from app.metrics import BURST_ORDERS_PUBLISHED, ORDERS_PRODUCED, SERVICE_HEALTH

logger = setup_logging("producer")

PRODUCTS = ["laptop", "phone", "headphones", "keyboard", "monitor"]
STATUSES = ["created", "paid", "shipped"]


class OrderProducer:
    def __init__(self) -> None:
        self.bootstrap = get_env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        self.topic = get_env("ORDER_TOPIC", "orders")
        self.interval = get_env_float("PRODUCER_INTERVAL_SECONDS", 2.0)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._burst_lock = threading.Lock()

        self.producer = Producer(
            {
                "bootstrap.servers": self.bootstrap,
                "client.id": "order-producer",
                "acks": "all",
                "queue.buffering.max.messages": 200000,
                "queue.buffering.max.kbytes": 1048576,
            }
        )
        self._ensure_topic()

    def _ensure_topic(self) -> None:
        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        metadata = admin.list_topics(timeout=10)
        if self.topic not in metadata.topics:
            logger.info("Creating Kafka topic", extra={"topic": self.topic})
            futures = admin.create_topics(
                [NewTopic(self.topic, num_partitions=6, replication_factor=1)]
            )
            for topic, future in futures.items():
                try:
                    future.result(timeout=15)
                    logger.info("Topic created", extra={"topic": topic, "partitions": 6})
                except Exception as exc:
                    logger.warning("Topic creation skipped", extra={"topic": topic, "error": str(exc)})

    def _delivery_callback(self, err, msg) -> None:
        if err:
            ORDERS_PRODUCED.labels(status="error").inc()
            SERVICE_HEALTH.labels(component="kafka_producer").set(0)
            logger.error("Kafka delivery failed", extra={"error": str(err)})
        else:
            ORDERS_PRODUCED.labels(status="success").inc()
            SERVICE_HEALTH.labels(component="kafka_producer").set(1)

    def _generate_order(self, burst: bool = False) -> dict:
        return {
            "order_id": str(uuid.uuid4()),
            "customer_id": f"cust-{random.randint(1000, 9999)}",
            "product": random.choice(PRODUCTS),
            "amount": round(random.uniform(19.99, 2499.99), 2),
            "status": random.choice(STATUSES),
            "created_at": datetime.now(timezone.utc).isoformat(),
            "burst": burst,
        }

    def publish_burst(self, count: int = 10000) -> dict:
        """
        Simulates Black Friday: 10,000 transactions hit Kafka instantly.
        Workers process 100 at a time per pod — Kafka holds the rest.
        """
        with self._burst_lock:
            logger.warning(
                "Traffic burst started",
                extra={"event": "traffic_burst_start", "count": count},
            )
            published = 0
            errors = 0
            for i in range(count):
                order = self._generate_order(burst=True)
                payload = json.dumps(order).encode("utf-8")
                try:
                    while True:
                        try:
                            self.producer.produce(
                                self.topic,
                                key=order["order_id"].encode("utf-8"),
                                value=payload,
                                callback=self._delivery_callback,
                            )
                            published += 1
                            BURST_ORDERS_PUBLISHED.inc()
                            break
                        except BufferError:
                            self.producer.poll(0.5)
                    if i % 500 == 0:
                        self.producer.poll(0)
                except Exception:
                    errors += 1
                    ORDERS_PRODUCED.labels(status="error").inc()

            self.producer.flush(30)
            logger.warning(
                "Traffic burst finished",
                extra={
                    "event": "traffic_burst_end",
                    "requested": count,
                    "published": published,
                    "errors": errors,
                },
            )
            return {"requested": count, "published": published, "errors": errors}

    def _run_loop(self) -> None:
        logger.info("Steady producer started", extra={"interval_seconds": self.interval})
        while not self._stop.is_set():
            order = self._generate_order()
            payload = json.dumps(order).encode("utf-8")
            try:
                self.producer.produce(
                    self.topic,
                    key=order["order_id"].encode("utf-8"),
                    value=payload,
                    callback=self._delivery_callback,
                )
                self.producer.poll(0)
            except BufferError:
                ORDERS_PRODUCED.labels(status="buffer_full").inc()
                self.producer.poll(1)
            except Exception as exc:
                ORDERS_PRODUCED.labels(status="error").inc()
                logger.exception("Failed to publish order", extra={"error": str(exc)})

            self._stop.wait(self.interval)

        self.producer.flush(5)
        logger.info("Steady producer stopped")

    def start(self) -> None:
        if not get_env_bool("ENABLE_STEADY_PRODUCER", False):
            logger.info("Steady producer disabled (burst-only mode)")
            return
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run_loop, name="order-producer", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=10)
