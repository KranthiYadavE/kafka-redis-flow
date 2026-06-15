# 10,000 Transactions vs 100 Concurrent Slots — Hands-On Lab

This is the **single use case** this project teaches: a payment/order burst overwhelms your Python workers, observability detects it, and infrastructure scales pods to catch up.

---

## The Real-Life Problem

| What happens | In this lab |
|--------------|-------------|
| 10,000 transactions arrive at once | `POST /load/burst` with `count: 10000` |
| Each Python pod handles **100 orders at a time** | `MAX_CONCURRENT_ORDERS=100` |
| Extra orders **wait in Kafka** (not lost) | Consumer lag metric grows |
| Prometheus detects lag + saturation | Alerts fire in ~1–2 min |
| Grafana shows the crisis visually | Dashboard panels turn red |
| **Pods increase** to drain the backlog | Docker autoscaler or K8s HPA/KEDA |
| On-call engineer gets paged | Alertmanager → alert-receiver |

---

## Step-by-Step Lab (Docker)

### 1. Start everything

```powershell
cd "c:\Users\HP\OneDrive\Desktop\New folder\KAFKA_REDIS FLOW"
docker compose up -d --build
```

Wait until all services are healthy (~90 seconds).

### 2. Open monitoring

| Tool | URL |
|------|-----|
| Grafana dashboard | http://localhost:3000/d/kafka-redis-flow |
| Prometheus alerts | http://localhost:9090/alerts |
| Alertmanager | http://localhost:9093 |
| Capacity API | http://localhost:8000/capacity |

Login: `admin` / `admin`

### 3. Check baseline (1 worker pod, 100 slots)

```powershell
curl http://localhost:8000/capacity
```

You should see:

```json
{
  "max_concurrent_orders": 100,
  "orders_in_flight": 0,
  "available_slots": 100,
  "utilization_ratio": 0
}
```

**Math:** 1 pod × 100 slots × ~6.6 orders/sec (0.15s each) ≈ **660 orders/minute**.  
10,000 orders ÷ 660 ≈ **15 minutes** with 1 pod. With 5 pods ≈ **3 minutes**.

### 4. Fire the 10,000 transaction burst

```powershell
curl -X POST http://localhost:8000/load/burst -H "Content-Type: application/json" -d "{\"count\": 10000}"
```

Or run the script:

```powershell
.\scripts\run-burst-lab.ps1
```

### 5. Watch what happens (in order)

```mermaid
sequenceDiagram
    participant You
    participant API
    participant Kafka
    participant Worker
    participant Prom as Prometheus
    participant AM as Alertmanager
    participant AS as Autoscaler

    You->>API: POST /load/burst 10000
    API->>Kafka: publish 10000 messages
    Worker->>Kafka: poll (max 100 in flight)
    Note over Worker: 9900 wait in Kafka
    Prom->>Prom: lag > 200 → alert fires
    AM->>AM: page on-call (webhook)
    Prom->>AS: lag + utilization high
    AS->>AS: scale workers 1 → 2 → 3...
    Worker->>Kafka: drain backlog faster
    Prom->>Prom: lag drops → alert resolves
```

**Grafana panels to watch:**

1. **Kafka Consumer Lag** — spikes to thousands
2. **Capacity Utilization** — hits ~1.0 (100/100 slots full)
3. **Orders In Flight** — pegged at 100 per worker
4. **Worker replicas** — check autoscaler logs

```powershell
docker compose logs -f autoscaler
docker compose logs -f alert-receiver
```

### 6. Verify autoscaler added pods

```powershell
docker compose ps order-processor-worker
```

You should see multiple worker containers after lag stays high.

Manual scale (if autoscaler is slow):

```powershell
docker compose up -d --scale order-processor-worker=4
```

Lag should drop faster with 4 pods (400 concurrent slots).

### 7. Confirm recovery

- Prometheus alerts go from **Firing** → **Inactive**
- `job:kafka_lag:sum` in Prometheus → query drops toward 0
- `/orders/stats` counts climb toward processed total

---

## What Each Tool Does in This Scenario

### Kafka
- **Buffer** — holds 10,000 messages safely while workers catch up
- **Never drops** messages (with `acks=all`)
- **Lag** = messages waiting = your scale signal

### Python (order-processor)
- **Semaphore** — only 100 concurrent `PROCESSING_DELAY` simulations
- **Backpressure** — stops polling when slots full; Kafka retains messages
- **Per-pod metrics** — `capacity_utilization_ratio`, `orders_in_flight`

### Prometheus
- Scrapes all worker pods every 15s
- **Recording rules** aggregate lag and utilization cluster-wide
- **Alert rules** fire when lag > 200 or utilization > 85%

### Grafana
- Visualizes the crisis: lag spike, flatlined capacity, throughput curve
- Log panel shows `capacity_backpressure` events

### Alertmanager → On-call
- `ScaleUpRequired` alert (critical) → webhook → `ON-CALL PAGE SIMULATION`
- Engineer opens runbook, confirms autoscaler/HPA, watches lag fall

### Autoscaler (Docker) / HPA+KEDA (Kubernetes)
- **Docker:** `services/autoscaler` queries Prometheus, runs `docker compose scale`
- **K8s HPA:** scales on CPU when workers are busy (`k8s/hpa-worker.yaml`)
- **K8s KEDA:** scales on Kafka lag directly (`k8s/keda-scaledobject.yaml`) — **production best practice**

---

## Kubernetes Version

```powershell
docker build -t order-processor:latest ./services/order-processor
kubectl apply -f k8s/
kubectl apply -f k8s/hpa-worker.yaml
# Optional: kubectl apply -f k8s/keda-scaledobject.yaml
kubectl port-forward svc/order-processor-api 8000:8000 -n kafka-redis-flow
curl -X POST http://localhost:8000/load/burst -H "Content-Type: application/json" -d "{\"count\": 10000}"
kubectl get hpa -n kafka-redis-flow -w
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| Lag never drops | Not enough workers | `docker compose up -d --scale order-processor-worker=5` |
| No alerts | Prometheus rules not loaded | Check http://localhost:9090/rules |
| Autoscaler not scaling | Docker socket / cooldown | `docker compose logs autoscaler` |
| Utilization always 0 | Workers not receiving | Check consumer group in kafka-exporter |

---

## Key Metrics Cheat Sheet

```promql
# Total backlog (the "10k waiting" number)
job:kafka_lag:sum

# Are pods maxed out?
job:capacity_utilization:avg

# Total concurrent capacity cluster-wide
job:total_processing_capacity:sum

# Throughput
job:processing_throughput:rate5m
```

---

## Production Takeaways

1. **Never try to process 10k in one Python process** — use Kafka as buffer + horizontal scale
2. **Alert on lag, not just CPU** — Kafka lag is the business-critical signal
3. **Set `MAX_CONCURRENT` / pool size explicitly** — know your per-pod limit
4. **HPA on CPU is a fallback; KEDA on Kafka lag is better**
5. **Always have a runbook** — see `docs/RUNBOOK.md`
