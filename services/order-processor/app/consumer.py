import json
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import cast

import redis
from confluent_kafka import Consumer, KafkaError

from app.config import get_env, get_env_float, get_env_int
from app.logging_config import setup_logging
from app.metrics import (
    CAPACITY_UTILIZATION,
    KAFKA_CONSUMER_LAG,
    MAX_CONCURRENT_ORDERS,
    ORDERS_CONSUMED,
    ORDERS_IN_FLIGHT,
    ORDERS_WAITING_FOR_SLOT,
    PROCESSING_LATENCY,
    REDIS_CACHE_HITS,
    REDIS_CACHE_MISSES,
    SERVICE_HEALTH,
)

logger = setup_logging("consumer")


class OrderConsumer:
    """
    Real-life constraint: each pod handles at most MAX_CONCURRENT orders at once.
    If 10,000 hit Kafka but capacity is 100, Kafka buffers the rest (lag grows).
    Scale workers until lag drops.
    """

    def __init__(self) -> None:
        self.bootstrap = get_env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        self.topic = get_env("ORDER_TOPIC", "orders")
        self.group = get_env("CONSUMER_GROUP", "order-processor-group")
        self.redis_url = get_env("REDIS_URL", "redis://redis:6379/0")
        self.instance_id = get_env("INSTANCE_ID", socket.gethostname())
        self.max_concurrent = get_env_int("MAX_CONCURRENT_ORDERS", 100)
        self.processing_delay = get_env_float("PROCESSING_DELAY_SECONDS", 0.15)

        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._slot_lock = threading.Lock()
        self._in_flight = 0

        MAX_CONCURRENT_ORDERS.set(self.max_concurrent)

        self.redis = redis.from_url(
            self.redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
        )
        self.consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap,
                "group.id": self.group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
                "session.timeout.ms": 30000,
                "max.poll.interval.ms": 300000,
                "client.id": f"consumer-{self.instance_id}",
            }
        )
        self._executor = ThreadPoolExecutor(
            max_workers=self.max_concurrent,
            thread_name_prefix="order-worker",
        )

    def _update_capacity_metrics(self) -> None:
        with self._slot_lock:
            in_flight = self._in_flight
        ORDERS_IN_FLIGHT.set(in_flight)
        ratio = in_flight / self.max_concurrent if self.max_concurrent else 0
        CAPACITY_UTILIZATION.set(round(ratio, 4))

    def _acquire_slot(self) -> None:
        while not self._stop.is_set():
            with self._slot_lock:
                if self._in_flight < self.max_concurrent:
                    self._in_flight += 1
                    self._update_capacity_metrics()
                    return
            ORDERS_WAITING_FOR_SLOT.inc()
            logger.warning(
                "Processing slots full — backpressure active",
                extra={
                    "event": "capacity_backpressure",
                    "max_concurrent": self.max_concurrent,
                    "instance_id": self.instance_id,
                },
            )
            time.sleep(0.05)

    def _release_slot(self) -> None:
        with self._slot_lock:
            self._in_flight = max(0, self._in_flight - 1)
        self._update_capacity_metrics()

    def _cache_key(self, order_id: str) -> str:
        return f"order:{order_id}"

    def _process_order(self, order: dict) -> None:
        start = time.perf_counter()
        order_id = order["order_id"]
        cache_key = self._cache_key(order_id)

        # Simulates DB/API/payment work — this is why 100 slots matter
        time.sleep(self.processing_delay)

        cached = self.redis.get(cache_key)
        if cached:
            REDIS_CACHE_HITS.inc()
        else:
            REDIS_CACHE_MISSES.inc()
            self.redis.setex(cache_key, 3600, json.dumps(order))
            self.redis.incr(f"stats:orders:{order['status']}")
            self.redis.lpush("stream:recent_orders", json.dumps(order))
            self.redis.ltrim("stream:recent_orders", 0, 99)
            logger.info(
                "Order processed",
                extra={
                    "order_id": order_id,
                    "event": "order_processed",
                    "instance_id": self.instance_id,
                },
            )

        PROCESSING_LATENCY.observe(time.perf_counter() - start)
        ORDERS_CONSUMED.labels(status="success").inc()

    def _handle_message(self, raw: bytes) -> None:
        try:
            order = json.loads(raw.decode("utf-8"))
            self._process_order(order)
        except Exception as exc:
            ORDERS_CONSUMED.labels(status="error").inc()
            logger.exception("Failed to process message", extra={"error": str(exc)})
        finally:
            self._release_slot()

    def _update_lag_metric(self) -> None:
        try:
            partitions = self.consumer.assignment()
            if not partitions:
                return
            total_lag = 0
            for partition in partitions:
                committed = self.consumer.committed([partition], timeout=5)
                if not committed or committed[0].offset < 0:
                    continue
                _, high = self.consumer.get_watermark_offsets(partition, timeout=5)
                lag = max(0, high - committed[0].offset)
                total_lag += lag
            KAFKA_CONSUMER_LAG.set(total_lag)
        except Exception as exc:
            logger.debug("Could not compute lag", extra={"error": str(exc)})

    def _run_loop(self) -> None:
        self.consumer.subscribe([self.topic])
        logger.info(
            "Consumer started",
            extra={
                "topic": self.topic,
                "group": self.group,
                "max_concurrent": self.max_concurrent,
                "processing_delay_seconds": self.processing_delay,
                "instance_id": self.instance_id,
                "event": "consumer_start",
            },
        )

        last_lag_check = 0.0
        while not self._stop.is_set():
            msg = self.consumer.poll(0.5)
            now = time.time()
            if now - last_lag_check > 5:
                self._update_lag_metric()
                self._update_capacity_metrics()
                last_lag_check = now

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                ORDERS_CONSUMED.labels(status="error").inc()
                logger.error("Kafka consumer error", extra={"error": str(msg.error())})
                SERVICE_HEALTH.labels(component="kafka_consumer").set(0)
                continue

            SERVICE_HEALTH.labels(component="kafka_consumer").set(1)
            self._acquire_slot()
            payload = msg.value()
            self._executor.submit(self._handle_message, payload)

        self._executor.shutdown(wait=True, cancel_futures=False)
        self.consumer.close()
        logger.info("Consumer stopped", extra={"instance_id": self.instance_id})

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        try:
            self.redis.ping()
            SERVICE_HEALTH.labels(component="redis").set(1)
        except redis.RedisError as exc:
            SERVICE_HEALTH.labels(component="redis").set(0)
            logger.error("Redis unavailable at startup", extra={"error": str(exc)})
        self._stop.clear()
        self._thread = threading.Thread(target=self._run_loop, name="order-consumer", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=15)

    def capacity_snapshot(self) -> dict:
        with self._slot_lock:
            in_flight = self._in_flight
        available = max(0, self.max_concurrent - in_flight)
        return {
            "instance_id": self.instance_id,
            "max_concurrent_orders": self.max_concurrent,
            "orders_in_flight": in_flight,
            "available_slots": available,
            "utilization_ratio": round(in_flight / self.max_concurrent, 4) if self.max_concurrent else 0,
            "processing_delay_seconds": self.processing_delay,
        }

    def get_recent_orders(self, limit: int = 10) -> list[dict]:
        raw = cast(list[str], self.redis.lrange("stream:recent_orders", 0, limit - 1))
        return [json.loads(item) for item in raw]

    def get_stats(self) -> dict:
        pipe = self.redis.pipeline()
        for status in ("created", "paid", "shipped"):
            pipe.get(f"stats:orders:{status}")
        values = pipe.execute()
        return {
            "created": int(values[0] or 0),
            "paid": int(values[1] or 0),
            "shipped": int(values[2] or 0),
        }
