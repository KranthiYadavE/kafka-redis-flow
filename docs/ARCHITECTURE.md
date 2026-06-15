# Architecture — Kafka Redis Flow

## System Purpose

This lab simulates a **real-time order processing pipeline**:

- Events enter through **Kafka** (durable, replayable log)
- A **consumer group** processes events in parallel
- **Redis** holds hot cache, counters, and a rolling recent-orders list
- **Observability** stack watches health and pages engineers when things break

---

## Component Responsibilities

### Kafka

| Concept | In this project |
|---------|-----------------|
| Topic | `orders` — single event stream |
| Partitions | 3 — allows parallel consumption |
| Key | `order_id` — keeps related events ordered per key |
| Consumer group | `order-processor-group` — coordinates offset commits |
| Replication | 1 (local dev only; use 3+ in production) |

**Why Kafka here?** Decouples producers from consumers. If Redis is slow, messages buffer in Kafka instead of being lost.

### Redis

| Key pattern | Type | Purpose |
|-------------|------|---------|
| `order:{id}` | String (JSON) | Idempotent cache, TTL 3600s |
| `stats:orders:{status}` | String (counter) | Aggregated counts |
| `stream:recent_orders` | List | Last 100 orders for API |

**Why Redis here?** Sub-millisecond reads for dashboards/API; offloads repeated processing.

### Order Processor Service

Three concurrent concerns in one container (production might split these):

1. **Producer thread** — generates traffic
2. **Consumer thread** — Kafka → Redis pipeline
3. **API** — health, metrics, debug endpoints

Metrics exported via `prometheus_client` on `/metrics`.

---

## Observability Pipeline

### Metrics path

```
App code → prometheus_client registry → /metrics HTTP
    ↓
Prometheus scrape (15s interval)
    ↓
TSDB storage (prometheus_data volume)
    ↓
Grafana PromQL queries → dashboard panels
    ↓
Alert rules evaluate → Alertmanager → on-call
```

### Logs path

```
logging.info(..., extra={structured fields})
    ↓
stdout → Docker json-file log driver
    ↓
Promtail (docker_sd_configs discovers containers)
    ↓
Loki push API
    ↓
Grafana LogQL queries
```

### Exporters

Dedicated sidecar-style containers expose infrastructure metrics:

- **kafka-exporter** — broker count, topic offsets, consumer lag
- **redis-exporter** — memory, connected clients, command rates

These are scraped the same way as application metrics.

---

## Alert Lifecycle

```mermaid
sequenceDiagram
    participant App
    participant Prom as Prometheus
    participant AM as Alertmanager
    participant OC as On-Call

    App->>Prom: metric: service_health=0
    loop every 15s
        Prom->>Prom: evaluate rule (for: 30s)
    end
    Prom->>AM: POST /api/v2/alerts (firing)
    AM->>AM: group, dedupe, route by severity
    AM->>OC: webhook POST
    OC->>OC: page engineer (Slack/PagerDuty)
    App->>Prom: metric: service_health=1
    Prom->>AM: resolved alert
    AM->>OC: resolved notification
```

### Severity routing

| Severity | Example alert | Receiver |
|----------|---------------|----------|
| `warning` | High latency, simulated failure | `oncall-warning` |
| `critical` | Consumer lag, Redis down, errors | `oncall-critical` |

`inhibit_rules` suppress warnings when a critical alert on the same service is firing.

---

## Docker Networking

All services share the Compose network `kafka-redis-flow_default`.

Internal hostnames:

- `kafka:29092` — broker (internal listener)
- `localhost:9092` — broker (host access)
- `redis:6379`
- `prometheus:9090`
- `grafana:3000`

Promtail mounts `/var/run/docker.sock` to discover containers — standard pattern for Docker log collection.

---

## Kubernetes Mapping

| Docker Compose | Kubernetes equivalent |
|----------------|----------------------|
| `service: redis` | Deployment + ClusterIP Service |
| `environment:` | ConfigMap + Secret |
| `ports:` | Service + Ingress |
| `volumes:` | PersistentVolumeClaim |
| `depends_on:` | init containers / readiness probes |
| Prometheus static_configs | ServiceMonitor (Prometheus Operator) |
| Promtail docker_sd | DaemonSet with node log paths |

Pod annotations on `order-processor`:

```yaml
prometheus.io/scrape: "true"
prometheus.io/port: "8000"
prometheus.io/path: "/metrics"
```

Prometheus Operator uses these to auto-configure scrape targets.

---

## Production Hardening Checklist

- [ ] Authentication on Kafka, Redis, Grafana
- [ ] TLS everywhere
- [ ] Secrets in K8s Secrets / Vault (not ConfigMaps)
- [ ] Resource limits and HPA
- [ ] Multi-AZ Kafka and Redis replication
- [ ] SLO-based alerts (error budget burn)
- [ ] Runbook links in every alert annotation
- [ ] Log PII redaction in Promtail pipeline
