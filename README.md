# FlowSluice

Dynamic consumption control for event-driven applications.
Pause consumption, preserve progress, resume on your terms.

FlowSluice pauses and resumes message consumption per topic and per consumer group, driven by one
row in your database. Paused partitions keep their offsets. When you resume, consumption continues
from where it stopped, with no lost or duplicated records. Your `@KafkaListener` code does not
change.

> Status: 0.1.0-SNAPSHOT. The API can still change before 1.0.0.

## Quick start

Add the starter (Gradle):

```kotlin
implementation("io.github.xeounxzxu.flowsluice:flowsluice-spring-boot-starter-kafka:0.1.0-SNAPSHOT")
```

Or with Maven:

```xml
<dependency>
    <groupId>io.github.xeounxzxu.flowsluice</groupId>
    <artifactId>flowsluice-spring-boot-starter-kafka</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Give your listener an `id`:

```java
@KafkaListener(id = "eventConsumer", groupId = "event-group", topics = {"topic-a", "topic-b", "topic-c"})
void onEvent(ConsumerRecord<String, String> record) { ... }
```

Bind it in `application.yml`:

```yaml
flowsluice:
  store: jdbc            # uses your DataSource; creates the flowsluice_policy table if missing
  poll-interval: 1s
  kafka:
    bindings:
      - listener-id: eventConsumer
        group-id: event-group
        destinations: [topic-a, topic-b, topic-c]
```

## Pause and resume

Pause from code:

```java
@Autowired FlowSluice flowSluice;

flowSluice.pause(ConsumptionTarget.of("event-group", "topic-a"), "alice", "downstream outage");
flowSluice.resume(ConsumptionTarget.of("event-group", "topic-a"), "alice", "recovered");
flowSluice.status();   // desired and observed state of every bound topic on this instance
```

The same from Kotlin. The API carries [JSpecify](https://jspecify.dev) nullness annotations, so
Kotlin sees `reason`, `updatedBy`, and `policy` as nullable and everything else as non-null:

```kotlin
flowSluice.pause(ConsumptionTarget.of("event-group", "topic-a"), "alice", null)

for (status in flowSluice.status()) {
    println("${status.target}: ${status.observed}, last change by ${status.policy?.updatedBy ?: "nobody"}")
}
```

Pause from SQL. Every instance picks up the change within `poll-interval`:

```sql
UPDATE flowsluice_policy SET desired_state = 'PAUSED', version = version + 1, updated_at = CURRENT_TIMESTAMP
 WHERE consumer_group = 'event-group' AND destination = 'topic-a';
```

If no row exists for a topic yet, insert one, or call `pause` once from code.

## How it works

- Each instance reads the policy table every `poll-interval` and pauses or resumes partitions on its
  Spring Kafka listener containers.
- A paused consumer keeps polling and heartbeating. It stays in its group, no rebalance happens,
  and no offset moves.
- When a rebalance or restart assigns a partition of a paused topic, the partition is paused inside
  the assignment callback. No record from it is delivered.
- If the database becomes unreachable, each instance keeps the last state it read. A paused topic
  does not resume because the database went down.

## Configuration

| Property | Default | Meaning |
| --- | --- | --- |
| `flowsluice.enabled` | `true` | Turns the auto-configuration on or off. |
| `flowsluice.store` | `jdbc` | `jdbc` uses the application `DataSource`. `memory` is for tests and local runs. |
| `flowsluice.poll-interval` | `1s` | How often each instance re-reads the store. |
| `flowsluice.default-state` | `running` | State of a topic with no stored row. This state also applies when the store is down at startup. |
| `flowsluice.jdbc.table` | `flowsluice_policy` | Policy table name. |
| `flowsluice.jdbc.initialize-schema` | `true` | Creates the table on startup when it is missing. |
| `flowsluice.kafka.bindings[].listener-id` | | `id` of the `@KafkaListener`. |
| `flowsluice.kafka.bindings[].group-id` | | Consumer group. Stored as `consumer_group`. |
| `flowsluice.kafka.bindings[].destinations` | | Topics of that listener that can be paused. |

## Modules

| Module | Contents |
| --- | --- |
| `flowsluice-core` | Domain model, `PolicyStore` and `ConsumerAdapter` SPIs, `FlowSluice` reconcile loop |
| `flowsluice-store-jdbc` | `JdbcPolicyStore` in plain JDBC (PostgreSQL, MySQL, H2) |
| `flowsluice-kafka` | `KafkaConsumerAdapter` for Spring Kafka |
| `flowsluice-spring-boot-starter-kafka` | Spring Boot auto-configuration |

## Build

Requires JDK 17 or newer. The Gradle wrapper downloads Gradle itself.

```bash
./gradlew build                 # compile, test, and package every module
./gradlew publishToMavenLocal   # install the SNAPSHOT into ~/.m2 for a local app to use
```

The PostgreSQL tests run when Docker is available and are skipped otherwise.

## Roadmap

| Version | Scope |
| --- | --- |
| 0.1.0 | DB flag control, per-topic pause and resume, offset preservation, Spring Boot starter |
| 0.2.0 | Multi-instance status, conflict prevention, management REST API |
| 0.3.0 | Dashboard, audit log, metrics, CLI |
| 1.0.0 | Stable public API, compatibility testing, Maven Central |
| 1.x | RabbitMQ, Pulsar, and Redis Streams adapters |

## License

[Apache License 2.0](LICENSE)
