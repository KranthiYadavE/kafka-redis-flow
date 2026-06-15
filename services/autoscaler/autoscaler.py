import logging
import os
import subprocess
import sys
import time

import httpx
from pythonjsonlogger.json import JsonFormatter

logger = logging.getLogger("autoscaler")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(
    JsonFormatter(
        fmt="%(asctime)s %(levelname)s %(message)s",
        rename_fields={"asctime": "timestamp", "levelname": "level"},
    )
)
logger.addHandler(handler)


class DockerAutoscaler:
    """
    Watches Prometheus metrics and scales order-processor-worker replicas.
    Mirrors Kubernetes HPA behavior for local Docker learning.
    """

    def __init__(self) -> None:
        self.prometheus_url = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
        self.compose_dir = os.getenv("COMPOSE_PROJECT_DIR", "/compose")
        self.worker_service = os.getenv("WORKER_SERVICE", "order-processor-worker")
        self.min_replicas = int(os.getenv("MIN_REPLICAS", "1"))
        self.max_replicas = int(os.getenv("MAX_REPLICAS", "5"))
        self.lag_scale_up = float(os.getenv("LAG_SCALE_UP_THRESHOLD", "200"))
        self.lag_scale_down = float(os.getenv("LAG_SCALE_DOWN_THRESHOLD", "30"))
        self.util_scale_up = float(os.getenv("UTIL_SCALE_UP_THRESHOLD", "0.75"))
        self.poll_seconds = int(os.getenv("POLL_SECONDS", "20"))
        self.cooldown_seconds = int(os.getenv("COOLDOWN_SECONDS", "60"))
        self.current_replicas = self.min_replicas
        self.last_scale_time = 0.0

    def query_prometheus(self, query: str) -> float:
        with httpx.Client(timeout=10) as client:
            resp = client.get(
                f"{self.prometheus_url}/api/v1/query",
                params={"query": query},
            )
            resp.raise_for_status()
            data = resp.json()["data"]["result"]
            if not data:
                return 0.0
            return float(data[0]["value"][1])

    def get_signals(self) -> dict:
        lag_query = (
            'sum(kafka_consumergroup_lag{consumergroup="order-processor-group"}) '
            "or sum(kafka_consumer_lag_estimate)"
        )
        util_query = "avg(capacity_utilization_ratio)"
        return {
            "kafka_lag": self.query_prometheus(lag_query),
            "avg_utilization": self.query_prometheus(util_query),
            "replicas": self.current_replicas,
        }

    def decide_replicas(self, lag: float, utilization: float) -> tuple[int, str]:
        target = self.current_replicas

        if lag > self.lag_scale_up or utilization > self.util_scale_up:
            target = min(self.max_replicas, self.current_replicas + 1)
            reason = "scale_up"
        elif lag < self.lag_scale_down and utilization < 0.4 and self.current_replicas > self.min_replicas:
            target = self.current_replicas - 1
            reason = "scale_down"
        else:
            reason = "steady"

        return target, reason

    def scale_workers(self, replicas: int) -> None:
        cmd = [
            "docker",
            "compose",
            "-f",
            f"{self.compose_dir}/docker-compose.yml",
            "up",
            "-d",
            "--no-recreate",
            "--scale",
            f"{self.worker_service}={replicas}",
        ]
        logger.info(
            "Scaling workers",
            extra={
                "event": "autoscale",
                "service": self.worker_service,
                "from_replicas": self.current_replicas,
                "to_replicas": replicas,
                "command": " ".join(cmd),
            },
        )
        subprocess.run(cmd, check=True, cwd=self.compose_dir)
        self.current_replicas = replicas
        self.last_scale_time = time.time()

    def run(self) -> None:
        logger.info(
            "Autoscaler started",
            extra={
                "event": "autoscaler_start",
                "min_replicas": self.min_replicas,
                "max_replicas": self.max_replicas,
                "lag_scale_up": self.lag_scale_up,
            },
        )
        while True:
            try:
                signals = self.get_signals()
                target, reason = self.decide_replicas(
                    signals["kafka_lag"],
                    signals["avg_utilization"],
                )
                logger.info(
                    "Autoscale evaluation",
                    extra={"event": "autoscale_eval", "reason": reason, **signals, "target_replicas": target},
                )

                now = time.time()
                if target != self.current_replicas and (now - self.last_scale_time) >= self.cooldown_seconds:
                    self.scale_workers(target)
                elif target != self.current_replicas:
                    logger.info(
                        "Scale deferred (cooldown)",
                        extra={"event": "autoscale_cooldown", "target_replicas": target},
                    )
            except Exception as exc:
                logger.exception("Autoscale loop error", extra={"error": str(exc)})

            time.sleep(self.poll_seconds)


if __name__ == "__main__":
    DockerAutoscaler().run()
