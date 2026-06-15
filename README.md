# Kafka Redis Flow — Full Observability Learning Lab

A **runnable end-to-end stack** that shows how Kafka, Redis, streaming, Prometheus, Grafana, Alertmanager, Loki, Docker, and Kubernetes fit together in production.

## What You Will Learn

| Topic | What happens in this project |
|-------|------------------------------|
| **Kafka streaming** | Producer publishes orders → consumer reads in a group |
| **Redis** | Processed orders cached with TTL, stats counters, recent list |
| **Metrics** | App exposes `/metrics` → Prometheus scrapes every 15s |
| **Dashboards** | Grafana queries Prometheus + Loki and renders panels |
| **Alerts** | Prometheus rules fire → Alertmanager routes → on-call webhook |
| **Logs** | JSON logs → Docker → Promtail → Loki → Grafana Explore |
| **Docker** | Everything runs as containers via `docker compose` |
| **Kubernetes** | Sample manifests show how the same app deploys to K8s |
| **Autoscaling** | 10k burst → lag ↑ → alerts → worker pods scale up |

---

## Primary Use Case: 10,000 Transactions, 100 Python Slots

**The one scenario this lab teaches:**

1. You inject **10,000 orders** at once (`POST /load/burst`)
2. Each worker pod processes only **100 orders concurrently** (real Python limit)
3. The other ~9,900 **wait safely in Kafka** (lag metric grows)
4. **Prometheus** detects lag + saturation → **alerts fire**
5. **Grafana** shows backlog, capacity, backpressure
6. **Autoscaler** adds worker pods (Docker) or **HPA/KEDA** (Kubernetes)
7. **On-call** gets paged via Alertmanager

```powershell
# Start stack
docker compose up -d --build

# Run the full lab script
.\scripts\run-burst-lab.ps1

# Or manually fire 10k
curl -X POST http://localhost:8000/load/burst -H "Content-Type: application/json" -d "{\"count\": 10000}"
```

Full walkthrough: **[docs/SCENARIO-10K-BURST.md](docs/SCENARIO-10K-BURST.md)**

---

## Architecture

```mermaid
flowchart TB
    subgraph app [Application]
        P[Producer Thread]
        C[Consumer Thread]
        API[FastAPI /metrics /health]
    end

    subgraph data [Data Layer]
        K[Kafka Topic: orders]
        R[Redis Cache + Lists]
    end

    subgraph observe [Observability]
        PR[Prometheus]
        GR[Grafana Dashboards]
        AM[Alertmanager]
        LO[Loki]
        PT[Promtail]
        OC[Alert Receiver = On-Call Demo]
    end

    subgraph export [Exporters]
        KE[kafka-exporter]
        RE[redis-exporter]
    end

    P -->|publish JSON| K
    K -->|consumer group| C
    C -->|SETEX / INCR / LPUSH| R
    API --> PR

    K --> KE --> PR
    R --> RE --> PR
    PR --> GR
    PR -->|alert rules| AM
    AM -->|webhook| OC
    app -->|stdout JSON logs| PT --> LO --> GR
```

### How an alert reaches an on-call engineer

1. **Instrument** — App exposes counters/gauges (`orders_consumed_total`, `service_health`).
2. **Scrape** — Prometheus pulls `/metrics` every 15 seconds.
3. **Evaluate** — Alert rules in `monitoring/prometheus/alerts/order-alerts.yml` run every 15s.
4. **Fire** — When `expr` is true for `for:` duration, alert becomes **Firing**.
5. **Route** — Alertmanager groups alerts and sends to receivers by `severity`.
6. **Page** — In production: PagerDuty/Opsgenie/Slack. Here: `alert-receiver` logs `ON-CALL PAGE SIMULATION`.
7. **Investigate** — Engineer opens Grafana dashboard + Loki logs, follows runbook.

---

## Quick Start

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Compose v2)

### 1. Start the stack

```powershell
cd "c:\Users\HP\OneDrive\Desktop\New folder\KAFKA_REDIS FLOW"
docker compose up -d --build
```

Wait ~60 seconds for Kafka and all health checks to pass.

### 2. Open the UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| **Grafana** | http://localhost:3000 | admin / admin |
| **Prometheus** | http://localhost:9090 | — |
| **Alertmanager** | http://localhost:9093 | — |
| **Order API** | http://localhost:8000/docs | — |
| **Recent orders** | http://localhost:8000/orders/recent | — |

Dashboard: **Kafka Redis Flow → Production Observability**

### 3. Trigger a demo alert (simulate on-call)

```powershell
curl -X POST http://localhost:8000/simulate/error
```

Then watch:

```powershell
docker compose logs -f alert-receiver
```

You should see `ON-CALL PAGE SIMULATION` JSON log lines.

Recover:

```powershell
curl -X POST http://localhost:8000/simulate/recover
```

### 4. Stop

```powershell
docker compose down
```

Add `-v` to wipe Prometheus/Loki/Grafana volumes.

---

## Data Flow: Kafka → Redis

1. **Producer** (`app/producer.py`) creates fake orders every 2 seconds.
2. Orders go to Kafka topic `orders` (3 partitions, key = `order_id`).
3. **Consumer** (`app/consumer.py`) reads in group `order-processor-group`.
4. For each order:
   - Cache key: `order:{order_id}` (TTL 1 hour)
   - Counter: `stats:orders:{status}`
   - Recent list: `stream:recent_orders` (last 100)

Redis key naming follows the `entity:id` pattern for clarity and cluster-safe design.

---

## Observability Deep Dive

### Prometheus — how metrics are collected

Config: `monitoring/prometheus/prometheus.yml`

| Job | Target | What it measures |
|-----|--------|------------------|
| `order-processor` | `:8000/metrics` | Throughput, latency, cache hits, health |
| `kafka-exporter` | `:9308` | Brokers, consumer groups, lag |
| `redis-exporter` | `:9121` | Memory, connections, commands |

Try a query in Prometheus UI:

```promql
rate(orders_consumed_total{status="success"}[1m])
```

### Grafana — how dashboards get their data

Grafana does **not** scrape metrics itself. It queries **datasources**:

- **Prometheus** → time-series graphs (throughput, lag, latency)
- **Loki** → log panels at the bottom of the dashboard

Dashboard JSON: `monitoring/grafana/dashboards/kafka-redis-flow.json`  
Auto-provisioned on startup via `monitoring/grafana/provisioning/`.

### Alert rules — when triggers fire

File: `monitoring/prometheus/alerts/order-alerts.yml`

Example:

```yaml
- alert: KafkaConsumerLagHigh
  expr: kafka_consumer_lag_estimate > 50
  for: 3m
  labels:
    severity: critical
```

- `expr` — PromQL condition
- `for` — must stay true this long (avoids flapping)
- `labels.severity` — used by Alertmanager routing

View active alerts: http://localhost:9090/alerts

### Logs — track, search, clean

| Stage | Tool | Purpose |
|-------|------|---------|
| **Emit** | Python JSON logger | Structured fields: `event`, `order_id`, `level` |
| **Collect** | Promtail | Reads Docker container logs via socket |
| **Store** | Loki | Indexes labels, compresses log lines |
| **Query** | Grafana Explore | `{container=~".*order-processor.*"} \|= "error"` |
| **Clean/retain** | Loki compactor | 7-day retention in `loki-config.yml` |
| **Rotate** | Docker json-file driver | max 10MB × 3 files per container |

**Production error workflow:**

1. Alert fires → open Grafana dashboard
2. Click log panel or Explore → filter `level="ERROR"` or `event="simulated_error"`
3. Correlate `order_id` / timestamp with metrics spike
4. Fix code → deploy → confirm alert resolves in Alertmanager

---

## Docker vs Kubernetes

### Docker Compose (local lab)

- One `docker-compose.yml` defines all services on a shared network.
- Service names (`kafka`, `redis`) are DNS hostnames inside the network.
- Volumes persist Prometheus/Loki/Grafana data between restarts.

### Kubernetes (production pattern)

Manifests in `k8s/`:

| File | Purpose |
|------|---------|
| `namespace.yaml` | Isolates resources |
| `configmap.yaml` | Non-secret env vars |
| `deployment-redis.yaml` | Redis pod + Service |
| `deployment-order-processor.yaml` | 2 replicas, probes, Prometheus annotations |

In K8s production you typically add:

- **Helm** charts for Kafka (Strimzi) and Redis (Bitnami)
- **Prometheus Operator** + ServiceMonitor CRDs for auto-discovery
- **Ingress** for Grafana
- **Secrets** for passwords and webhook URLs
- **HorizontalPodAutoscaler** on consumer lag metrics

Build and load image for local K8s:

```powershell
docker build -t order-processor:latest ./services/order-processor
kubectl apply -f k8s/
```

---

## Project Layout

```
KAFKA_REDIS FLOW/
├── docker-compose.yml          # Full stack
├── services/
│   ├── order-processor/        # Kafka + Redis streaming app
│   └── alert-receiver/         # Simulates PagerDuty/Slack webhook
├── monitoring/
│   ├── prometheus/             # Scrape config + alert rules
│   ├── alertmanager/           # Routing to on-call
│   ├── grafana/                # Dashboards + datasources
│   ├── loki/                   # Log storage + retention
│   └── promtail/               # Log shipping from Docker
├── k8s/                        # Kubernetes manifests
└── docs/
    ├── ARCHITECTURE.md         # Detailed system design
    └── RUNBOOK.md              # On-call troubleshooting steps
```

---

## Useful Commands

```powershell
# Stream all logs
docker compose logs -f

# Only app logs
docker compose logs -f order-processor

# Redis CLI
docker compose exec redis redis-cli KEYS "order:*"

# Kafka topic inspect
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:29092 --topic orders --from-beginning --max-messages 5

# Check Prometheus targets
start http://localhost:9090/targets
```

---

## Next Steps for Real Production

1. Replace `alert-receiver` with PagerDuty/Opsgenie/Slack webhook in `alertmanager.yml`
2. Add OpenTelemetry traces (Jaeger/Tempo) for distributed tracing
3. Use managed Kafka (Confluent Cloud) and Redis (Redis Cloud/ElastiCache)
4. Enable TLS + ACLs on Kafka and Redis
5. Add CI/CD pipeline to build/push images and deploy to K8s

See `docs/RUNBOOK.md` for step-by-step incident response.
