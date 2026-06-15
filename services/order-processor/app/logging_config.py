import logging
import sys

from pythonjsonlogger.json import JsonFormatter


def setup_logging(service_name: str = "order-processor") -> logging.Logger:
    """Structured JSON logs — easy to query in Loki/Grafana."""
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    handler = logging.StreamHandler(sys.stdout)
    formatter = JsonFormatter(
        fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
        rename_fields={"asctime": "timestamp", "levelname": "level", "name": "logger"},
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.propagate = False
    return logger
