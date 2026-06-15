# On-Call Runbook — Kafka Redis Flow

Use this when an alert fires in Grafana/Prometheus/Alertmanager.

---

## 6. KafkaConsumerLagHigh / ScaleUpRequired (critical)

**Symptom:** `job:kafka_lag:sum > 200` — the 10k burst scenario.

**This means:** Kafka is holding messages your Python pods can't process yet.

**Fix:**

```powershell
# Watch autoscaler add pods
docker compose logs -f autoscaler

# Manual scale (4 pods = 400 concurrent slots)
docker compose up -d --scale order-processor-worker=4
```

**Verify:** Grafana "Kafka Backlog" panel drops; `ScaleUpRequired` alert resolves.

---

## 2. RedisDown (critical)

**Symptom:** `service_health{component="redis"} == 0`.

**Check:**

```powershell
docker compose exec redis redis-cli ping
docker compose logs redis
```

**Fix:**

```powershell
docker compose restart redis
docker compose restart order-processor
```

**Verify:** `curl http://localhost:8000/health` and Redis memory panel in Grafana.

---

## 3. OrderProcessingErrors (critical)

**Symptom:** `rate(orders_consumed_total{status="error"}[5m]) > 0.1`.

**Check Loki/Grafana logs:**

```logql
{container=~".*order-processor.*"} |= "Failed to process"
```

**Common causes:**

- Malformed JSON in Kafka message
- Redis connection timeout
- Code bug after deploy

**Fix:** Identify stack trace in logs → patch → redeploy → confirm error rate drops.

---

## 4. HighOrderProcessingLatency (warning)

**Symptom:** p95 processing time > 500ms for 2 minutes.

**Check:**

- Redis memory near limit (eviction causing misses)
- Kafka rebalance in logs
- CPU throttling (K8s: `kubectl top pods`)

**Fix:**

- Increase Redis `maxmemory`
- Add consumer replicas
- Optimize Redis commands (pipeline batch writes)

---

## 5. SimulatedProductionFailure (warning — demo)

**Symptom:** Someone called `POST /simulate/error`.

**Fix:** `POST /simulate/recover` or wait for manual recovery.

---

## Log Investigation Cheat Sheet

| Goal | LogQL |
|------|-------|
| All errors | `{container=~".*order-processor.*"} \| json \| level="ERROR"` |
| Specific order | `{container=~".*order-processor.*"} \| json \| order_id="..."` |
| On-call pages | `{container=~".*alert-receiver.*"} \|= "ON-CALL"` |
| Cache events | `{container=~".*order-processor.*"} \| json \| event="cache_hit"` |

---

## Escalation

1. **L1 (0–15 min):** Restart affected container, check dashboard
2. **L2 (15–60 min):** Kafka/Redis deep dive, offset reset if needed
3. **L3 (60+ min):** Infrastructure team — broker failure, disk full, network partition

---

## Post-Incident

1. Confirm all alerts **Resolved** in http://localhost:9093
2. Document root cause
3. Add/adjust alert threshold if false positive
4. Add metric or log field if blind spot discovered
