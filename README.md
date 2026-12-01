# OrderPulse

**A Kafka-backed order event processor with partition-aware consumption and idempotent PostgreSQL writes.**

OrderPulse is a small, runnable distributed-systems project that demonstrates how a backend service can publish order lifecycle events to Kafka, process them through a consumer group, and maintain a PostgreSQL projection safely when events are delivered more than once.

The project focuses on the engineering mechanics behind event-driven systems: partition keys, ordering boundaries, consumer groups, offsets, database transactions, and idempotent processing. It is an educational, locally executable implementation—not a production-ready messaging platform.

## What it does

OrderPulse publishes three types of order lifecycle events:

1. `ORDER_CREATED`
2. `PAYMENT_COMPLETED`
3. `ORDER_SHIPPED`

Each event carries a stable event ID, an order ID, an event type, and a per-order sequence number. The producer uses `orderId` as the Kafka record key, so events for the same order are routed to the same partition under a fixed partition count and partitioning configuration.

The consumer deserializes the JSON event and applies it to PostgreSQL. Two database tables support this:

- `orders` stores the latest known state of each order.
- `processed_events` records event IDs already applied, preventing a repeated delivery from applying the same business update again.

## Architecture

```mermaid
flowchart TD
    P[Java OrderPulse producer] -->|key = orderId, value = JSON| K[Kafka topic: order-events]
    K --> P0[Partition 0]
    K --> P1[Partition 1]
    K --> P2[Partition 2]
    P0 --> C[Java OrderConsumer / consumer group]
    P1 --> C
    P2 --> C
    C --> R[OrderRepository]
    R --> T[PostgreSQL transaction]
    T --> O[(orders)]
    T --> E[(processed_events)]
    C -->|commit offsets after successful batch processing| K
```

### Local topology

| Component | Local configuration | Responsibility |
|---|---|---|
| Kafka | `localhost:9092` | Retained event log and consumer-group coordination |
| Kafka topic | `order-events`, 3 partitions | Distributes order events for parallel consumption |
| PostgreSQL | `localhost:5433` from the host; port `5432` inside Compose | Stores order state and processed event IDs |
| Java producer | Maven application | Serializes and publishes order events |
| Java consumer | Maven application, group `order-projection-db` | Reads events, updates PostgreSQL, then commits offsets |

Kafka and PostgreSQL run in Docker Compose. The Java application is currently run locally through Maven.

## Event contract

Kafka record key:

```text
ORD-101
```

Kafka record value:

```json
{
  "eventId": "evt-ORD-101-1",
  "orderId": "ORD-101",
  "eventType": "ORDER_CREATED",
  "sequence": 1
}
```

The fields have separate meanings:

| Field | Meaning |
|---|---|
| `eventId` | Identity of this particular business event; stable across a retry/replay of that event |
| `orderId` | Business entity identifier and Kafka partition key |
| `eventType` | Lifecycle transition represented by the event |
| `sequence` | Per-order business sequence; not a Kafka offset |

A Kafka offset is a record's position within one partition. An event sequence describes the business order for one order. An event ID identifies the event. These are not interchangeable.

## Order state transitions

The repository accepts the following simple lifecycle:

| Event | Required sequence | Expected previous state | Resulting state |
|---|---:|---|---|
| `ORDER_CREATED` | 1 | No existing order | `ORDER_CREATED` |
| `PAYMENT_COMPLETED` | 2 | `ORDER_CREATED`, sequence 1 | `PAYMENT_COMPLETED` |
| `ORDER_SHIPPED` | 3 | `PAYMENT_COMPLETED`, sequence 2 | `ORDER_SHIPPED` |

The SQL update checks the expected current state and sequence. An unexpected transition fails rather than silently advancing an invalid order state.

## Idempotency and delivery semantics

For each event, `OrderRepository` performs the following work in one PostgreSQL transaction:

1. Insert the event into `processed_events` using `ON CONFLICT (event_id) DO NOTHING`.
2. If the event ID already exists, treat the delivery as a duplicate and skip the business update.
3. Otherwise, apply the corresponding order-state transition.
4. Commit the PostgreSQL transaction.

The consumer commits Kafka offsets only after it has processed the records returned by a poll successfully.

This design provides **at-least-once consumption with idempotent database effects**. If the process commits PostgreSQL and crashes before committing the Kafka offset, Kafka can deliver the event again; the `processed_events` primary key prevents the database business update from being applied twice.

This is **not end-to-end exactly-once processing**. Kafka producer idempotence protects against certain producer retry duplicates; it does not deduplicate a deliberate application-level replay using the same event ID, nor does it atomically coordinate an external PostgreSQL transaction with a Kafka offset commit.

### Database constraints

`orders`:

- `order_id` is the primary key.
- `current_status` is restricted to the supported lifecycle states.
- `last_sequence` must be positive.

`processed_events`:

- `event_id` is the primary key.
- `(order_id, event_sequence)` is unique, preventing two different event IDs from claiming the same sequence for one order.
- `event_sequence` must be positive.

## Technology stack

| Technology | Use |
|---|---|
| Java 17 | Producer, consumer, event model and repository |
| Apache Kafka 4.4.0 | Event streaming and consumer groups |
| Kafka Java Client 4.4.0 | Native producer and consumer APIs |
| PostgreSQL 17 | Durable order projection and deduplication state |
| PostgreSQL JDBC | Java database access |
| Jackson Databind 3.3.0 | JSON serialization/deserialization |
| Maven | Build and dependency management |
| Docker Compose | Local Kafka and PostgreSQL infrastructure |

## Repository layout

```text
orderpulse/
├── compose.yaml
├── pom.xml
└── src/
    ├── main/
    │   ├── java/com/orderpulse/
    │   │   ├── OrderPulseApplication.java
    │   │   ├── OrderConsumer.java
    │   │   ├── OrderEvent.java
    │   │   ├── OrderRepository.java
    │   │   └── DatabaseConnectionTest.java
    │   └── resources/db/
    │       └── schema.sql
    └── test/
        └── ... (if tests are added)
```

`DatabaseConnectionTest` is a small connectivity check used during development; it is not part of the event-processing path.

## Run locally

### Prerequisites

- Java 17
- Maven
- Docker Desktop with Docker Compose

### 1. Start infrastructure

From the repository root:

```bash
docker compose up -d
docker compose ps
```

Check startup logs if needed:

```bash
docker compose logs --tail=30 kafka
docker compose logs --tail=30 postgres
```

Wait until Kafka reports that the broker has started and PostgreSQL reports that it is ready to accept connections.

### 2. Create the Kafka topic

The demo uses one broker, three partitions, and replication factor one:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic order-events \
  --partitions 3 \
  --replication-factor 1
```

Inspect it:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic order-events
```

### 3. Create the PostgreSQL schema

The schema is stored in the repository and applied explicitly:

```bash
docker compose exec -T postgres psql \
  -U orderpulse -d orderpulse \
  < src/main/resources/db/schema.sql
```

The local Compose configuration uses the development database credentials defined in `compose.yaml`. Do not reuse these credentials outside a local environment.

### 4. Build the Java application

```bash
mvn clean compile
```

### 5. Start the consumer first

In Terminal 1:

```bash
mvn exec:java \
  -Dexec.mainClass="com.orderpulse.OrderConsumer" \
  -Dexec.args="consumer-1"
```

The current demo consumer runs for a bounded 90-second window and uses the group ID `order-projection-db`. Its initial offset reset policy is `latest`, so for a fresh consumer group, start it and wait for its partition assignment before publishing the demo events. This avoids starting from the older experiment records already present in the topic.

### 6. Publish the six demo events

In Terminal 2, while the consumer is running:

```bash
mvn exec:java \
  -Dexec.mainClass="com.orderpulse.OrderPulseApplication"
```

The producer publishes six JSON events for `ORD-101`, `ORD-202`, and `ORD-303`, waiting for the broker acknowledgement for each send and printing the returned topic partition and offset.

The event IDs are deterministic so the same logical events can be replayed to demonstrate database deduplication.

## Verify the result

### Order projection

```bash
docker compose exec postgres psql \
  -U orderpulse -d orderpulse \
  -c "SELECT order_id, current_status, last_sequence FROM orders ORDER BY order_id;"
```

Expected state after the six demo events:

| order_id | current_status | last_sequence |
|---|---|---:|
| ORD-101 | ORDER_SHIPPED | 3 |
| ORD-202 | PAYMENT_COMPLETED | 2 |
| ORD-303 | ORDER_CREATED | 1 |

### Processed event count

```bash
docker compose exec postgres psql \
  -U orderpulse -d orderpulse \
  -c "SELECT COUNT(*) AS total_processed_events FROM processed_events;"
```

Expected count after the first successful processing of the six demo events: `6`.

### Inspect processed events

```bash
docker compose exec postgres psql \
  -U orderpulse -d orderpulse \
  -c "SELECT event_id, order_id, event_type, event_sequence FROM processed_events ORDER BY order_id, event_sequence;"
```

### Inspect consumer-group offsets and lag

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group order-projection-db
```

When the bounded consumer process has exited, the group may report no active members. Its committed offsets remain available for inspection. A lag of zero means the group's committed position has reached the current log end; it does not independently prove that every business operation was correct, so verify PostgreSQL as well.

## Design decisions and trade-offs

### Why use `orderId` as the Kafka key?

Events for one order should be handled in partition order. Using `orderId` as the key routes that order's events to the same partition while the partition count and partitioning configuration remain unchanged. Different order IDs can map to the same partition; different keys are not guaranteed to receive different partitions.

Kafka guarantees order within a partition, not a global order across all partitions. The producer in this demo sends events sequentially and waits for each acknowledgement. A production design with multiple concurrent producers would also need to establish how conflicting events for the same order are sequenced at the source.

### Why three partitions?

Three partitions make it possible for up to three consumers in one consumer group to own partitions concurrently for this topic. More consumers than partitions do not increase the maximum number of active partition owners. More partitions also do not automatically guarantee balanced work; a hot order key can concentrate traffic in one partition.

### Why manual offset commits?

The consumer disables automatic commits and commits after processing the records returned by a poll. This makes the relationship between processing and offset progress explicit. A crash before the offset commit can lead to redelivery, which the database idempotency mechanism is designed to handle.

### Why PostgreSQL for deduplication?

The uniqueness constraint on `processed_events.event_id` is enforced by the database and participates in the same transaction as the order update. An in-memory set would not survive process restarts and would not coordinate safely across consumer instances.

## Verified locally

The following behaviours were observed during the development run:

- Kafka 4.4.0 started successfully in Docker Compose.
- PostgreSQL 17 started successfully and accepted JDBC connections from the Java application.
- The `order-events` topic was created with three partitions and replication factor one.
- The Java producer published keyed events and received partition/offset metadata.
- A consumer group with three active consumers was observed with one partition assigned to each consumer in that run.
- The database-integrated consumer processed six JSON events.
- PostgreSQL contained the expected three order states and six processed-event rows.
- The consumer group's committed offsets reached the log end with zero lag after processing.

The duplicate replay and deliberate crash-between-database-commit-and-offset-commit scenarios were part of the planned validation, but their successful execution was not captured in the development results. They should be run before describing those behaviours as experimentally demonstrated.

## Limitations

OrderPulse intentionally keeps the infrastructure small. The following limitations are important:

- **Single Kafka broker, replication factor one:** there is no broker-level fault tolerance. `acks=all` with one in-sync replica does not provide multi-broker durability.
- **Local development credentials:** credentials are in the Compose configuration and Java repository. A deployed environment should use secrets or environment-based configuration.
- **Local Java process:** only Kafka and PostgreSQL are containerized. The Java application is launched through Maven on the host.
- **Bounded consumer lifetime:** the consumer exits after 90 seconds; it is a demo process, not a continuously supervised service.
- **No retry topic or DLQ:** transient and poison-message handling are not fully implemented.
- **No production observability:** there is no metrics endpoint, dashboard, alerting, or load-test report.
- **No end-to-end exactly-once transaction:** PostgreSQL commits and Kafka offset commits are separate systems and are not one distributed atomic transaction.
- **Simplified event contract:** JSON is used directly without schema registry or schema-evolution policy.

## Possible next improvements

1. Add automated unit and integration tests for valid transitions, duplicate IDs, sequence conflicts, and rollback behaviour.
2. Add a controlled crash hook after PostgreSQL commit and before Kafka offset commit; verify that redelivery is skipped by the database.
3. Containerize the Java application and add a Compose profile for a fully containerized local demo.
4. Move credentials and connection settings to environment variables.
5. Add retry/DLQ handling and structured logs.
6. Add a reproducible load test reporting throughput, processing latency, and consumer lag. Do not publish performance claims without measured results.
7. Run a multi-broker Kafka setup to demonstrate replication, ISR behaviour, and broker-failure recovery.

## Cleanup

Stop and remove the OrderPulse containers and network:

```bash
docker compose down
```

This preserves the named PostgreSQL volume. To also delete the local PostgreSQL data volume, use the following destructive command only when you intentionally want a clean database:

```bash
docker compose down -v
```

---

**Project status:** locally executable Kafka-to-PostgreSQL event-processing demo. Its core publishing, consumption, and database projection path was verified. Duplicate replay and controlled crash recovery remain explicit validation items rather than claimed results.
