import logging
import sys
from datetime import datetime, timezone

from fastapi import FastAPI, Request
from pythonjsonlogger.json import JsonFormatter

logger = logging.getLogger("oncall")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(
    JsonFormatter(
        fmt="%(asctime)s %(levelname)s %(message)s",
        rename_fields={"asctime": "timestamp", "levelname": "level"},
    )
)
logger.addHandler(handler)

app = FastAPI(title="On-Call Alert Receiver (Demo)")


def _log_alert(severity: str, payload: dict) -> dict:
    alerts = payload.get("alerts", [])
    for alert in alerts:
        labels = alert.get("labels", {})
        annotations = alert.get("annotations", {})
        status = alert.get("status", "unknown")
        logger.info(
            "ON-CALL PAGE SIMULATION",
            extra={
                "event": "oncall_alert",
                "severity": severity,
                "status": status,
                "alertname": labels.get("alertname"),
                "service": labels.get("service"),
                "summary": annotations.get("summary"),
                "description": annotations.get("description"),
                "fired_at": datetime.now(timezone.utc).isoformat(),
            },
        )
    return {
        "received": len(alerts),
        "severity": severity,
        "message": "In production this webhook hits PagerDuty/Opsgenie/Slack",
    }


@app.post("/alerts/warning")
async def warning_alerts(request: Request):
    return _log_alert("warning", await request.json())

 
@app.post("/alerts/critical")
async def critical_alerts(request: Request):
    return _log_alert("critical", await request.json())


@app.get("/health")
def health():
    return {"status": "ok"}
