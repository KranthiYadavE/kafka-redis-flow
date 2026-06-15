from prometheus_client import Counter, Gauge, Histogram, Info

ORDERS_PRODUCED = Counter(
    "orders_produced_total",
    "Total orders published to Kafka",
    ["status"],
)

BURST_ORDERS_PUBLISHED = Counter(
    "burst_orders_published_total",
    "Orders published during a traffic burst",
)

ORDERS_CONSUMED = Counter(
    "orders_consumed_total",
    "Total orders consumed from Kafka",
    ["status"],
)

PROCESSING_LATENCY = Histogram(
    "order_processing_seconds",
    "Time to process an order end-to-end",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0),
)

REDIS_CACHE_HITS = Counter(
    "redis_cache_hits_total",
    "Redis cache lookups that returned a value",
)

REDIS_CACHE_MISSES = Counter(
    "redis_cache_misses_total",
    "Redis cache lookups with no value",
)

KAFKA_CONSUMER_LAG = Gauge(
    "kafka_consumer_lag_estimate",
    "Approximate consumer lag on this pod (messages behind latest offset)",
)

ORDERS_IN_FLIGHT = Gauge(
    "orders_in_flight",
    "Orders currently being processed on this pod",
)

MAX_CONCURRENT_ORDERS = Gauge(
    "max_concurrent_orders",
    "Maximum concurrent orders this pod can process (Python capacity limit)",
)

CAPACITY_UTILIZATION = Gauge(
    "capacity_utilization_ratio",
    "orders_in_flight / max_concurrent_orders on this pod (0.0 to 1.0+)",
)

ORDERS_WAITING_FOR_SLOT = Counter(
    "orders_waiting_for_processing_slot_total",
    "Times consumer paused because all processing slots were full",
)

SERVICE_HEALTH = Gauge(
    "service_health",
    "1 = healthy, 0 = unhealthy",
    ["component"],
)

SERVICE_INFO = Info(
    "order_processor",
    "Static service metadata for dashboards",
)
