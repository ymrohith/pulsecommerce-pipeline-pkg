# PulseCommerce — Activity/Event Tracking Pipeline

A single Spring Boot application that captures user activity, streams it through
Kafka, and aggregates it into live analytics. One repo, one deployable, one
`mvn spring-boot:run`.

It demonstrates the two learning goals end to end:

- **High-throughput ingestion** — a REST endpoint accepts events and returns
  `202 Accepted` in single-digit milliseconds; the producer send is non-blocking.
- **Consumer groups** — a Kafka Streams topology reads the same topic as its own
  consumer group (`analytics-group`), with its own offsets, and scales across
  instances.

## One app, but the topic is still the boundary

Ingestion and analytics live in one process for convenience, but they
communicate **only through the `activity-events` Kafka topic** — never via
in-memory calls. The producer writes to the topic; the Streams topology reads it
back as a separate consumer group. That decoupling is why this could be split
into two services later (the notification service, say) with no logic changes.

```
              ┌──────────────────────────── one Spring Boot app ───────────────────────────┐
  HTTP POST   │                                                                             │
 /api/v1/track│   TrackingController ─► ActivityEventProducer ──► (activity-events topic)    │
 ────────────►│                                                          │                  │
              │                                                          ▼                  │
              │                            Kafka Streams  [ application.id = analytics-group ]
              │                              ├─ filter PAGE_VIEW ─ 5min count → pageviews-per-user
              │                              ├─ re-key productId ─ 5min count → trending-products
              │                              └─ groupBy "ALL"    ─ 5min count → traffic-per-5min
              │                                                          │ Interactive Queries
              │   GET /api/v1/analytics/* ◄── AnalyticsController ◄───────┘                  │
              │   GET /  (dashboard, polls every 2s)                                         │
              └─────────────────────────────────────────────────────────────────────────────┘
```

## Prerequisites

- JDK 21+, Maven 3.8+
- Docker + Docker Compose

## Run it

### 1. Start Kafka

```bash
docker compose up -d
```

Single-broker Kafka (KRaft, no ZooKeeper) on `localhost:9092`, plus Kafka UI at
<http://localhost:8085>.

### 2. Start the app

```bash
mvn spring-boot:run
```

Serves on **:8080**. On startup it creates the `activity-events` topic and the
Streams app begins consuming from the beginning.

### 3. Generate traffic

```bash
./scripts/generate-traffic.sh 10     # ~10 events/sec
```

Or post manually:

```bash
curl -i -X POST http://localhost:8080/api/v1/track \
  -H "Content-Type: application/json" \
  -d '{ "userId": "user-42", "eventType": "ADD_TO_CART",
        "page": "/products/widget", "productId": "prod-999" }'
```

### 4. Watch the dashboard

Open <http://localhost:8080> — the "live" indicator pulses, the traffic panel
fills, products rank themselves, and you can look up any user (e.g. `user-42`).

API directly:

```bash
curl 'http://localhost:8080/api/v1/analytics/traffic?minutes=30'
curl 'http://localhost:8080/api/v1/analytics/trending?minutes=30&top=10'
curl 'http://localhost:8080/api/v1/analytics/users/user-42/pageviews?minutes=30'
```

While the stream is starting you'll get `503 analytics warming up` with a
`Retry-After` — the dashboard shows this as "warming up…".

## Test it (no Docker)

```bash
mvn test
```

- `IngestionIntegrationTest` — embedded Kafka; posts over real HTTP and asserts
  the event lands on the topic keyed by `userId`, and that a missing `userId` is
  rejected with 400.
- `AnalyticsTopologyTest` — runs the real topology through a
  `TopologyTestDriver` in memory, asserting per-user/per-window page-view counts,
  exclusion of non-page-views, product interaction counts, and total traffic.

## Prove the two learning goals

### High-throughput ingestion

Load-test the endpoint with [`hey`](https://github.com/rakyll/hey):

```bash
echo '{"userId":"load-user","eventType":"PAGE_VIEW","page":"/"}' > body.json
hey -m POST -T application/json -D body.json -n 50000 -c 100 \
  http://localhost:8080/api/v1/track
```

The latency histogram should show `202`s returning in low single-digit
milliseconds — the send is non-blocking, so the HTTP thread never waits on the
broker. Watch consumer lag catch up in Kafka UI afterward.

### Consumer groups (scaling)

Start a **second instance** on another port:

```bash
SERVER_PORT=8081 mvn spring-boot:run
```

Both instances run the analytics topology under the same `application.id`
(`analytics-group`), so Kafka **splits the 6 partitions between their two
analytics consumers** — the group now processes in parallel. Watch the
rebalance in the logs; in Kafka UI, `analytics-group` shows two members sharing
the partitions. Stop one and the other takes over all 6. This is the core
consumer-group lesson made visible.

(Each instance also exposes `/api/v1/track`; send traffic to either.)

## How producer and stream stay compatible

- **One shared model.** Both sides use the same `ActivityEvent` /
  `EventType` — agreement by construction.
- **Headerless JSON.** The producer ships JSON without type headers; the
  `JacksonSerde` on the Streams side reads bytes straight into the type.
- **Event-time windowing.** A custom `TimestampExtractor` windows on each
  event's own `eventTime`, not broker append time.

## Notes & trade-offs

- **One process, by choice.** Splitting ingestion and analytics into separate
  deployables is what you'd do in production so they scale and fail
  independently. They're merged here for a single, easy-to-run learning project
  — but the topic boundary is intact, so splitting them is mechanical.
- **Total-traffic hotspot.** Collapsing every event onto key `ALL` funnels all
  records to one task. Fine at demo scale; shard the key in production.
- **No grace period.** Windows use `ofSizeWithNoGrace`; since `eventTime ≈ now`,
  late data is negligible. Add grace if you replay old data.
- **Single-instance queries.** Interactive Queries read local stores. For
  multi-instance key lookups you'd route via `KafkaStreams.queryMetadataForKey`.

## Project layout

```
src/main/java/com/pulsecommerce/
  PulseCommerceApplication.java     // single main
  Topics.java                       // shared topic name
  model/                            // ActivityEvent, EventType (shared)
  ingestion/                        // KafkaTopicConfig, producer, controller
  analytics/                        // Streams topology, serde, query service, controller
    dto/                            // WindowCount, ProductCount
  web/                              // GlobalExceptionHandler (400s + 503s)
src/main/resources/
  application.yml                   // producer + streams config, port 8080
  static/index.html                 // live dashboard
src/test/java/com/pulsecommerce/
  IngestionIntegrationTest.java     // embedded Kafka
  AnalyticsTopologyTest.java        // TopologyTestDriver
scripts/generate-traffic.sh
docker-compose.yml
```
