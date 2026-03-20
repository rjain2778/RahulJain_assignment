# Kafka Data Replication Project — Step-by-Step Instructions

---

## 0. Mental Model First: What Are You Actually Building?

Before writing a single line of code, internalize this pipeline:

```
[Producer App]
     |
     v
[Primary Kafka] --- commit-log topic (WAL, 1 partition, 60s retention for testing)
     |
     v
[Enhanced MirrorMaker 2]  <-- YOU MODIFY THIS
     |
     v
[Standby Kafka] --- primary.commit-log topic (1 partition)
```

MirrorMaker 2 (MM2) is the bridge. It reads from the primary and writes to the standby. The two failure modes you must handle are:

- **Log Truncation**: Primary deletes old messages (retention), MM2 tries to resume from a now-deleted offset → **silent data loss**
- **Topic Reset**: Someone deletes and recreates `commit-log` on the primary → **MM2 crashes or stalls**

---

## PHASE 1 — Environment Setup

### Step 1.1 — Fork the Kafka Repository

1. Go to `https://github.com/apache/kafka`
2. Fork it to your own GitHub account
3. Locally clone your fork:
   ```bash
   cd kafka_replication
   git checkout v4.0.0
   git checkout -b feat/mm2-fault-tolerance
   ```
4. **Why v4.0.0?** It is the specified version; MM2 source lives under `connect/mirror/` in this repo.

---

### Step 1.2 — Understand the MM2 Source Layout

Navigate to the relevant package:
```
connect/mirror/src/main/java/org/apache/kafka/connect/mirror/
```

Key files you will touch:

| File | Role |
|---|---|
| `MirrorSourceTask.java` | The Kafka Connect **task** that polls the source and produces to the target. This is the main execution loop. |
| `MirrorSourceConnector.java` | Manages task lifecycle, offset mapping, partition assignment. |
| `Checkpoint.java` | Offset tracking data structure. |
| `OffsetSyncStore.java` | Stores offset mappings between source and target. |

**Read `MirrorSourceTask.java` end-to-end before touching anything.** Understand:
- `poll()` — the main loop: fetches records from source, emits to the Connect framework
- How it tracks the current offset per partition
- Where it calls `consumer.seek()` or handles `OffsetOutOfRangeException`

---

### Step 1.3 — Set Up Docker Infrastructure

Create `docker-compose.yml` with these services:

```
primary-kafka      → KRaft mode, port 9092
standby-kafka      → KRaft mode, port 9093
mirrormaker2       → your custom-built image
producer           → your CLI app image
```

**Why KRaft (no ZooKeeper)?** Kafka 4.0.0 has removed ZooKeeper. Use the `apache/kafka:4.0.0` image.

Minimal environment variables for each Kafka node:
```yaml
KAFKA_NODE_ID: 1
KAFKA_PROCESS_ROLES: broker,controller
KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://primary-kafka:9092
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@primary-kafka:9093
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

For the commit-log topic on primary, set:
```
log.retention.ms=60000
```
This enables the truncation test — messages expire after 60 seconds.

---

### Step 1.4 — Create Topics via Init Container or Script

Use a `kafka-topics.sh` init step in docker-compose (using `depends_on` + a shell script):
```bash
# On primary
kafka-topics.sh --create --topic commit-log --partitions 1 --replication-factor 1 \
  --config log.retention.ms=60000 --bootstrap-server primary-kafka:9092

# On standby (MM2 can auto-create, but being explicit is safer)
kafka-topics.sh --create --topic primary.commit-log --partitions 1 --replication-factor 1 \
  --bootstrap-server standby-kafka:9093
```

---

## PHASE 2 — Task 1: Commit Log Producer (Java)

### Step 2.1 — Project Structure

Create a standalone Maven project inside the repo or as a sibling directory:

```
producer/
  pom.xml
  src/main/java/com/replication/producer/
    CommitLogProducer.java
    Event.java
  Dockerfile
```

**Why a separate Maven project and not inside the Kafka Gradle build?** The producer is a deployable CLI application with its own Docker image. Keeping it separate avoids polluting the Kafka build graph and makes the Dockerfile simpler.

---

### Step 2.2 — pom.xml Dependencies

```xml
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.replication</groupId>
  <artifactId>commit-log-producer</artifactId>
  <version>1.0.0</version>
  <packaging>jar</packaging>

  <properties>
    <maven.compiler.source>17</maven.compiler.source>
    <maven.compiler.target>17</maven.compiler.target>
  </properties>

  <dependencies>
    <!-- Kafka client for producing messages -->
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-clients</artifactId>
      <version>4.0.0</version>
    </dependency>
    <!-- Jackson for JSON serialization -->
    <dependency>
      <groupId>com.fasterxml.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
      <version>2.17.0</version>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <!-- Fat JAR so the Docker image only needs a JRE, not Maven -->
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-shade-plugin</artifactId>
        <version>3.5.2</version>
        <executions>
          <execution>
            <phase>package</phase>
            <goals><goal>shade</goal></goals>
            <configuration>
              <transformers>
                <transformer implementation=
                  "org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                  <mainClass>com.replication.producer.CommitLogProducer</mainClass>
                </transformer>
              </transformers>
            </configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>
```

---

### Step 2.3 — Event.java (Data Model)

```java
package com.replication.producer;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents a single commit-log event matching the required JSON schema:
 * {
 *   "event_id": "...",
 *   "timestamp": 1724684407,
 *   "op_type": "UPDATE",
 *   "key": "doc:8f7b",
 *   "value": { "status": "archived" }
 * }
 *
 * Jackson maps field names via @JsonProperty annotations so the Java
 * naming convention (camelCase) does not affect the wire format.
 */
public class Event {

    @JsonProperty("event_id")
    private final String eventId;

    @JsonProperty("timestamp")
    private final long timestamp;

    @JsonProperty("op_type")
    private final String opType;

    @JsonProperty("key")
    private final String key;

    @JsonProperty("value")
    private final EventValue value;

    public Event(String eventId, long timestamp, String opType,
                 String key, EventValue value) {
        this.eventId   = eventId;
        this.timestamp = timestamp;
        this.opType    = opType;
        this.key       = key;
        this.value     = value;
    }

    public String     getEventId()   { return eventId; }
    public long       getTimestamp() { return timestamp; }
    public String     getOpType()    { return opType; }
    public String     getKey()       { return key; }
    public EventValue getValue()     { return value; }

    /** Nested value object — maps to {"status": "..."} in JSON. */
    public static class EventValue {
        @JsonProperty("status")
        private final String status;

        public EventValue(String status) { this.status = status; }
        public String getStatus()        { return status; }
    }
}
```

---

### Step 2.4 — CommitLogProducer.java

```java
package com.replication.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;

/**
 * CLI application that produces exactly N events to the commit-log topic.
 *
 * Usage:  java -jar producer.jar --count N
 *
 * Design notes:
 *  - Standard Kafka Java client; no wrapper libraries.
 *  - Synchronous send via Future.get() guarantees ordering and surfaces
 *    broker errors immediately rather than silently dropping messages.
 *  - ObjectMapper is constructed once (it is thread-safe and expensive
 *    to instantiate).
 *  - bootstrap.servers is read from the KAFKA_BOOTSTRAP_SERVERS env var
 *    so the same Docker image works in any network without rebuilding.
 */
public class CommitLogProducer {

    private static final String TOPIC           = "commit-log";
    private static final String DEFAULT_BROKERS = "primary-kafka:9092";

    private static final List<String> OP_TYPES = List.of("INSERT", "UPDATE", "DELETE");
    private static final List<String> STATUSES = List.of("active", "archived", "pending");

    public static void main(String[] args) throws Exception {
        int count = parseCount(args);

        String brokers = System.getenv()
                              .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BROKERS);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                  StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                  StringSerializer.class.getName());
        // acks=all: wait for all in-sync replicas to acknowledge each message.
        // Guarantees durability; appropriate for a WAL producer.
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        ObjectMapper mapper = new ObjectMapper();
        Random       random = new Random();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                Event  event  = buildEvent(random);
                String json   = mapper.writeValueAsString(event);

                ProducerRecord<String, String> record =
                        new ProducerRecord<>(TOPIC, event.getKey(), json);

                // .get() blocks until the broker acknowledges or throws.
                // For a test tool, confirmed delivery takes priority over throughput.
                producer.send(record).get();

                if ((i + 1) % 100 == 0) {
                    System.out.printf("Produced %d / %d messages%n", i + 1, count);
                }
            }
        }

        System.out.printf("Done. Produced %d messages to '%s'.%n", count, TOPIC);
    }

    /** Builds a single event with randomized fields and a fresh UUID. */
    private static Event buildEvent(Random random) {
        String eventId = UUID.randomUUID().toString();
        long   ts      = System.currentTimeMillis() / 1000L;
        String opType  = OP_TYPES.get(random.nextInt(OP_TYPES.size()));
        // Key format: "doc:<first 4 hex chars of a UUID>" — matches the spec example
        String key     = "doc:" + UUID.randomUUID().toString().substring(0, 4);
        String status  = STATUSES.get(random.nextInt(STATUSES.size()));

        return new Event(eventId, ts, opType, key, new Event.EventValue(status));
    }

    /**
     * Parses --count N from argv.
     * Fails fast with a clear message if the argument is missing or invalid.
     *
     * Iterates over pairs (args[i], args[i+1]) looking for "--count".
     * Throws IllegalArgumentException rather than returning -1 so the
     * caller never proceeds with a nonsensical count.
     */
    private static int parseCount(String[] args) {
        for (int i = 0; i < args.length - 1; i++) {
            if ("--count".equals(args[i])) {
                try {
                    int n = Integer.parseInt(args[i + 1]);
                    if (n <= 0) {
                        throw new IllegalArgumentException(
                                "--count must be a positive integer, got: " + n);
                    }
                    return n;
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException(
                            "Invalid --count value: '" + args[i + 1] + "'");
                }
            }
        }
        throw new IllegalArgumentException(
                "Required argument --count N is missing.\nUsage: java -jar producer.jar --count N");
    }
}
```

---

### Step 2.5 — Dockerfile for Producer (Multi-Stage)

```dockerfile
# ── Stage 1: Build ──────────────────────────────────────────
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app

# Download dependencies in a separate layer so Docker caches them.
# The fat JAR will only be rebuilt when source files change.
COPY pom.xml .
RUN mvn dependency:go-offline -q

COPY src ./src
RUN mvn package -q -DskipTests

# ── Stage 2: Run ────────────────────────────────────────────
# Smaller JRE-only image (~80 MB vs ~500 MB for the Maven image)
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=build /app/target/commit-log-producer-1.0.0.jar producer.jar

ENTRYPOINT ["java", "-jar", "producer.jar"]
# CMD is left empty so --count N passes through from docker compose run
```

**Why multi-stage?** The Maven build image is ~500 MB. The final JRE image is ~80 MB. Shipping only the compiled fat JAR reduces Docker image size and keeps CI/CD pull times fast.

---

## PHASE 3 — Task 2: Log Truncation Detection in MM2

### Step 3.1 — Understand the Failure Mode

Timeline of a truncation event:
1. MM2 successfully replicates offsets 0–999, stores checkpoint at offset 999
2. MM2 pauses (or lags behind due to backpressure)
3. Primary's 60 s retention deletes offsets 0–799
4. MM2 resumes — its stored checkpoint says "next fetch = offset 800"
5. Broker's log start offset is now 800 — so Kafka would serve MM2 offset 800+
6. **Gap: offsets 800–999 were never replicated AND are now permanently gone**

The real danger is the gap between MM2's *last replicated offset* and the broker's *earliest available offset*. That gap is data that was never replicated and can never be recovered.

### Step 3.2 — Where to Add Detection

In `MirrorSourceTask.java`, call the check **at the top of `poll()`**, before any record is fetched.

**Why at the top of `poll()` and not in `start()`?**
`start()` runs once at task initialization and catches gaps only at startup. Truncation can happen at any time while MM2 is running slowly or under backpressure. Checking every `poll()` cycle catches runtime truncation too.

### Step 3.3 — New File: LogTruncationException.java

Create this file in the same package as `MirrorSourceTask`:

```java
// connect/mirror/src/main/java/org/apache/kafka/connect/mirror/LogTruncationException.java
package org.apache.kafka.connect.mirror;

import org.apache.kafka.connect.errors.ConnectException;

/**
 * Thrown when a gap is detected between MM2's last replicated offset
 * and the broker's earliest available offset, indicating messages were
 * permanently lost due to log retention before replication completed.
 *
 * This is intentionally fail-fast. Silent data loss in a Write-Ahead Log
 * replication scenario corrupts the DR cluster's state in ways that may
 * not be observable for a long time. A failed task is immediately visible
 * via the Connect REST API and operator dashboards; a silent skip is not.
 *
 * Extends ConnectException so the Connect framework automatically marks
 * the task as FAILED and surfaces the error in task status.
 */
public class LogTruncationException extends ConnectException {

    private final String topic;
    private final int    partition;
    private final long   lastReplicatedOffset;
    private final long   earliestAvailableOffset;

    public LogTruncationException(String topic, int partition,
                                  long lastReplicatedOffset,
                                  long earliestAvailableOffset) {
        super(String.format(
            "Log truncation detected on %s-%d: "
            + "last replicated offset=%d, broker earliest offset=%d, "
            + "approximately %d messages lost permanently.",
            topic, partition,
            lastReplicatedOffset,
            earliestAvailableOffset,
            earliestAvailableOffset - lastReplicatedOffset - 1
        ));
        this.topic                   = topic;
        this.partition               = partition;
        this.lastReplicatedOffset    = lastReplicatedOffset;
        this.earliestAvailableOffset = earliestAvailableOffset;
    }

    public String getTopic()                   { return topic; }
    public int    getPartition()               { return partition; }
    public long   getLastReplicatedOffset()    { return lastReplicatedOffset; }
    public long   getEarliestAvailableOffset() { return earliestAvailableOffset; }
}
```

### Step 3.4 — Truncation Detection Method in MirrorSourceTask.java

Add these imports to `MirrorSourceTask`:

```java
import java.util.Map;
import java.util.Set;
import org.apache.kafka.common.TopicPartition;
```

Add this private method to the class body:

```java
/**
 * Checks every assigned source partition for log truncation before
 * fetching any records.
 *
 * Algorithm:
 *   For each partition:
 *     nextFetchOffset     = consumer.position(tp)
 *                           (the offset MM2 will request on the next fetch)
 *     brokerBeginOffset   = consumer.beginningOffsets(tp)
 *                           (the earliest offset still available on the broker)
 *
 *     If brokerBeginOffset > nextFetchOffset:
 *       Messages [nextFetchOffset .. brokerBeginOffset - 1] are gone.
 *       Throw LogTruncationException (fail-fast).
 *
 * Why beginningOffsets() and not endOffsets()?
 *   endOffsets() returns the latest written offset — not relevant here.
 *   beginningOffsets() returns the earliest *still available* offset,
 *   which is exactly the boundary we compare against.
 *
 * Performance: beginningOffsets() is a metadata RPC, not a record fetch.
 * Brokers cache log start offsets in memory. This call takes ~1 ms and
 * is safe to issue on every poll() cycle.
 */
private void checkForLogTruncation() {
    Set<TopicPartition> assignedPartitions = consumer.assignment();
    if (assignedPartitions.isEmpty()) {
        return;
    }

    // Single batched metadata RPC for all partitions
    Map<TopicPartition, Long> beginningOffsets =
            consumer.beginningOffsets(assignedPartitions);

    for (TopicPartition tp : assignedPartitions) {
        long nextFetchOffset   = consumer.position(tp);
        long brokerBeginOffset = beginningOffsets.getOrDefault(tp, 0L);

        // nextFetchOffset == 0 means MM2 has not replicated anything yet
        // for this partition. No gap is possible on the very first run.
        if (nextFetchOffset == 0) {
            continue;
        }

        if (brokerBeginOffset > nextFetchOffset) {
            long lostCount = brokerBeginOffset - nextFetchOffset;
            log.error(
                "LOG TRUNCATION DETECTED — topic={} partition={} "
                + "nextFetchOffset={} brokerBeginOffset={} lostMessages={}. "
                + "Messages purged by retention before replication completed. "
                + "Failing task to prevent silent data loss on DR cluster.",
                tp.topic(), tp.partition(),
                nextFetchOffset, brokerBeginOffset, lostCount
            );
            throw new LogTruncationException(
                tp.topic(),
                tp.partition(),
                nextFetchOffset - 1,  // last offset MM2 successfully handled
                brokerBeginOffset
            );
        }
    }
}
```

### Step 3.5 — Wire the Check into poll()

Add one call at the very top of the existing `poll()` method:

```java
@Override
public List<SourceRecord> poll() throws InterruptedException {

    // ── NEW (Task 2): fail-fast before fetching if truncation detected ──
    checkForLogTruncation();
    // ────────────────────────────────────────────────────────────────────

    // ... rest of the existing poll() implementation unchanged ...
}
```

**What happens when `LogTruncationException` is thrown?**
The Connect framework catches any `ConnectException` from `poll()` and transitions the task to `FAILED`. The failure is visible immediately at `GET /connectors/{name}/tasks/0/status`. No operator log-scraping required.

---

## PHASE 4 — Task 3: Topic Reset (Delete + Recreate) Handling

### Step 4.1 — Understand the Failure Mode

Timeline of a topic reset:
1. MM2 is replicating `commit-log` (offsets 0–999, checkpoint stored)
2. Operator deletes `commit-log` and immediately recreates it
3. New `commit-log` starts at offset 0 with a fresh leader epoch
4. MM2's consumer has its stored offset at 1000 (from `__consumer_offsets`)
5. **Scenario A**: Broker returns `OFFSET_OUT_OF_RANGE` → MM2 crashes
6. **Scenario B**: If `auto.offset.reset=latest`, MM2 silently skips new data entirely

The definitive Kafka-native signal of topic recreation is a **leader epoch regression**. Each partition's leader epoch increments monotonically on every leadership change. Deleting and recreating a topic resets the epoch to 0 — a backward jump that is impossible in normal operation.

### Step 4.2 — New Field in MirrorSourceTask

Add this field declaration alongside the existing fields (near the `consumer` field):

```java
// Tracks the highest leader epoch observed per source partition.
// A decrease in epoch is the definitive signal that the partition
// was deleted and recreated — impossible in normal Kafka operation.
private final Map<TopicPartition, Integer> lastSeenLeaderEpoch = new HashMap<>();
```

Add the import:
```java
import java.util.HashMap;
```

### Step 4.3 — Topic Reset Detection Method

Add this private method to `MirrorSourceTask`:

```java
import java.time.Instant;
import java.util.Collections;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;

/**
 * Inspects the leader epoch embedded in every record of a polled batch.
 * A leader epoch lower than the last observed epoch for that partition
 * is unambiguous evidence the partition was deleted and recreated.
 *
 * Why check per-record instead of calling AdminClient.describeTopics()?
 *   - The leader epoch is already present in every ConsumerRecord at zero
 *     extra network cost.
 *   - An AdminClient call on every poll() cycle would add latency and
 *     a dependency on admin credentials.
 *   - The per-record check detects the reset on the very first record
 *     returned after MM2 resumes — no delay.
 *
 * Why leader epoch and not offset comparison?
 *   Offsets reset to 0 on topic recreation, but they also start at 0
 *   for a brand-new consumer with no prior checkpoint. Leader epoch is
 *   the only signal that is unambiguously tied to partition recreation.
 *
 * @param records the raw ConsumerRecords returned by consumer.poll()
 */
private void detectTopicReset(ConsumerRecords<byte[], byte[]> records) {
    for (ConsumerRecord<byte[], byte[]> record : records) {
        // Older brokers (pre-2.4) may omit the leader epoch — skip gracefully
        if (!record.leaderEpoch().isPresent()) {
            continue;
        }

        int            currentEpoch = record.leaderEpoch().get();
        TopicPartition tp           = new TopicPartition(
                                          record.topic(), record.partition());
        Integer        knownEpoch   = lastSeenLeaderEpoch.get(tp);

        if (knownEpoch != null && currentEpoch < knownEpoch) {
            // Epoch went backwards — partition was deleted and recreated
            log.warn(
                "TOPIC RESET DETECTED — topic={} partition={} "
                + "previousEpoch={} currentEpoch={} detectedAt={}. "
                + "Partition was deleted and recreated. "
                + "Resubscribing from beginning offset.",
                tp.topic(), tp.partition(),
                knownEpoch, currentEpoch,
                Instant.now()
            );
            handleTopicReset(tp);
        }

        // Always keep track of the highest epoch seen so far
        if (knownEpoch == null || currentEpoch > knownEpoch) {
            lastSeenLeaderEpoch.put(tp, currentEpoch);
        }
    }
}
```

### Step 4.4 — Recovery Method

```java
/**
 * Recovers from a confirmed topic reset by seeking the consumer to
 * the beginning of the recreated partition.
 *
 * Recovery steps:
 *  1. Seek the source consumer to offset 0 of the affected partition.
 *     The next poll() cycle will fetch the very first new message.
 *  2. Clear the stale leader-epoch entry for this partition so the
 *     new baseline epoch is learned cleanly from the next batch.
 *  3. Log the recovery action at INFO level so operators can confirm
 *     the event in the log trail.
 *
 * Why NOT fail-fast here (unlike log truncation)?
 *   Log truncation is an unplanned event causing irrecoverable data loss.
 *   A topic reset is a deliberate operational action — the operator
 *   intentionally cleared the source log. Auto-recovering keeps the DR
 *   cluster synchronized with the new source without requiring a manual
 *   task restart.
 *
 * Why clear the epoch tracking entry?
 *   After recovery the consumer position is 0 and the new epoch is
 *   unknown. Keeping the old epoch baseline would cause the next record
 *   (which will have epoch 0) to be misidentified as another reset.
 *   Removing the entry means the first record after recovery establishes
 *   the new baseline cleanly.
 *
 * @param tp the TopicPartition that was reset
 */
private void handleTopicReset(TopicPartition tp) {
    // Seek the consumer to the very beginning of the recreated partition
    consumer.seekToBeginning(Collections.singletonList(tp));

    // Clear the stale epoch so the new baseline is learned on next poll
    lastSeenLeaderEpoch.remove(tp);

    log.info(
        "Topic reset recovery complete — topic={} partition={}. "
        + "Consumer seeked to offset 0. Replication will resume from start.",
        tp.topic(), tp.partition()
    );
}
```

### Step 4.5 — OffsetOutOfRange Fallback Handler

This handles the case where MM2 was fully paused during the reset and has no records to inspect for the epoch change. Wrap the `consumer.poll()` call in the existing `poll()` method:

```java
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;

// Replace the existing bare consumer.poll() call with:
ConsumerRecords<byte[], byte[]> records;
try {
    records = consumer.poll(pollTimeout);
} catch (OffsetOutOfRangeException e) {
    // The broker rejected our stored offset outright.
    // This happens when MM2 was paused across a topic reset and the
    // stored offset no longer exists on the recreated partition.
    log.warn(
        "OffsetOutOfRangeException caught for partitions={}. "
        + "Treating as topic reset — recovering each affected partition.",
        e.offsetOutOfRangePartitions().keySet()
    );
    for (TopicPartition tp : e.offsetOutOfRangePartitions().keySet()) {
        handleTopicReset(tp);
    }
    // Return empty list this cycle; next poll() fetches from offset 0
    return Collections.emptyList();
}
```

### Step 4.6 — Wire Both Checks into poll()

The complete `poll()` method structure showing all insertion points:

```java
@Override
public List<SourceRecord> poll() throws InterruptedException {

    // ── NEW (Task 2): detect log truncation before fetching ──────────────
    checkForLogTruncation();
    // ─────────────────────────────────────────────────────────────────────

    ConsumerRecords<byte[], byte[]> records;
    try {
        records = consumer.poll(pollTimeout);
    } catch (OffsetOutOfRangeException e) {
        // ── NEW (Task 3): recover from topic reset via OOOR exception ────
        log.warn("OffsetOutOfRangeException on partitions={}, recovering.",
                 e.offsetOutOfRangePartitions().keySet());
        for (TopicPartition tp : e.offsetOutOfRangePartitions().keySet()) {
            handleTopicReset(tp);
        }
        return Collections.emptyList();
        // ──────────────────────────────────────────────────────────────────
    }

    // ── NEW (Task 3): detect topic reset via leader epoch regression ──────
    detectTopicReset(records);
    // ─────────────────────────────────────────────────────────────────────

    // ... rest of existing record processing logic unchanged ...
}
```

---

## PHASE 5 — Build and Dockerize Modified MM2

### Step 5.1 — Build Only the Mirror Module

```bash
# From the root of your Kafka fork
./gradlew :connect:mirror:jar -x test
```

Output:
```
connect/mirror/build/libs/kafka-connect-mirror-4.0.0.jar
```

**Why `-x test`?** The full Kafka test suite takes 30+ minutes. Build fast during development; run tests before submitting the PR.

### Step 5.2 — Dockerfile for MM2

```dockerfile
FROM apache/kafka:4.0.0

# Replace only the MM2 jar. All other Kafka jars and scripts are untouched.
# The file name must exactly match the jar in /opt/kafka/libs/ — verify
# the exact name with: docker run apache/kafka:4.0.0 ls /opt/kafka/libs/ | grep mirror
COPY connect/mirror/build/libs/kafka-connect-mirror-4.0.0.jar \
     /opt/kafka/libs/kafka-connect-mirror-4.0.0.jar

COPY mm2.properties /opt/kafka/config/mm2.properties

CMD ["/opt/kafka/bin/connect-mirror-maker.sh", "/opt/kafka/config/mm2.properties"]
```

### Step 5.3 — MM2 Configuration (mm2.properties)

```properties
clusters = primary, standby
primary.bootstrap.servers = primary-kafka:9092
standby.bootstrap.servers = standby-kafka:9093

primary->standby.enabled = true
primary->standby.topics = commit-log

replication.factor = 1
checkpoints.topic.replication.factor = 1
heartbeats.topic.replication.factor = 1
offset-syncs.topic.replication.factor = 1

# earliest: MM2 starts from offset 0 if no prior checkpoint exists.
# latest would silently skip pre-existing messages on first run.
consumer.auto.offset.reset = earliest

# Flush offset syncs every 5 seconds.
# Longer intervals increase the apparent "unreplicated" window seen by
# checkForLogTruncation(), increasing the risk of a false positive.
emit.offset-syncs.interval.seconds = 5
```

---

## PHASE 6 — Automation Scripts

### Step 6.1 — run_challenge.sh

```bash
#!/bin/bash
set -e

GREEN="\033[32m"; RED="\033[31m"; BOLD="\033[1m"; RESET="\033[0m"
pass() { echo -e "${GREEN}[PASS]${RESET} $1"; }
fail() { echo -e "${RED}[FAIL]${RESET} $1"; exit 1; }

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 1: Normal replication
# ─────────────────────────────────────────────────────────────────────────────
echo -e "\n${BOLD}=== SCENARIO 1: Normal Replication ===${RESET}"

docker compose run --rm producer --count 1000
echo "Waiting 20 s for MM2 to replicate..."
sleep 20

STANDBY_OFFSET=$(docker compose exec standby-kafka \
  kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list standby-kafka:9093 \
  --topic primary.commit-log --time -1 \
  | awk -F: '{print $3}')

if [ "${STANDBY_OFFSET:-0}" -ge 1000 ]; then
    pass "Standby received $STANDBY_OFFSET messages (expected >= 1000)"
else
    fail "Standby only has $STANDBY_OFFSET messages — replication failed"
fi

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 2: Log Truncation Detection
# ─────────────────────────────────────────────────────────────────────────────
echo -e "\n${BOLD}=== SCENARIO 2: Log Truncation ===${RESET}"

docker compose pause mirrormaker2

docker compose run --rm producer --count 500

echo "Waiting 70 s for 60 s retention to expire..."
sleep 70

docker compose unpause mirrormaker2
sleep 15

if docker compose logs mirrormaker2 | grep -q "LOG TRUNCATION DETECTED"; then
    pass "MM2 detected log truncation"
else
    fail "MM2 did NOT detect log truncation"
fi

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 3: Topic Reset Recovery
# ─────────────────────────────────────────────────────────────────────────────
echo -e "\n${BOLD}=== SCENARIO 3: Topic Reset ===${RESET}"

# Restart MM2 to clear the failed state from scenario 2
docker compose restart mirrormaker2
sleep 10

docker compose pause mirrormaker2

docker compose exec primary-kafka \
  kafka-topics.sh --delete --topic commit-log \
  --bootstrap-server primary-kafka:9092

sleep 3

docker compose exec primary-kafka \
  kafka-topics.sh --create --topic commit-log \
  --partitions 1 --replication-factor 1 \
  --config log.retention.ms=60000 \
  --bootstrap-server primary-kafka:9092

docker compose run --rm producer --count 200

docker compose unpause mirrormaker2
sleep 20

if docker compose logs mirrormaker2 | grep -q "TOPIC RESET DETECTED"; then
    pass "MM2 detected topic reset"
else
    fail "MM2 did NOT detect topic reset"
fi

if docker compose logs mirrormaker2 | grep -q "Topic reset recovery complete"; then
    pass "MM2 recovered and is replicating from offset 0"
else
    fail "MM2 did NOT log recovery completion"
fi

echo -e "\n${BOLD}All scenarios complete.${RESET}"
```

---

## PHASE 7 — Testing and Verification

### Step 7.1 — Success Criteria Per Scenario

| Scenario | Success Signal | Failure Signal |
|---|---|---|
| Normal replication | Standby offset ≥ 1000 | Standby offset < 1000 |
| Log truncation | MM2 logs `LOG TRUNCATION DETECTED` + task status = FAILED | MM2 continues silently past the gap |
| Topic reset | MM2 logs `TOPIC RESET DETECTED` + `Topic reset recovery complete` + new messages appear on standby | MM2 crashes without recovery OR silently skips new messages |

### Step 7.2 — Log Monitoring Commands

```bash
# Watch MM2 logs live
docker compose logs -f mirrormaker2

# Check Connect task status via REST API
curl -s http://localhost:8083/connectors/MirrorSourceConnector/tasks/0/status | jq

# Count messages on standby (latest offset = total message count)
docker compose exec standby-kafka \
  kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list standby-kafka:9093 \
  --topic primary.commit-log --time -1
```

### Step 7.3 — Key Log Grep Patterns

```bash
# Confirm truncation detection fired
docker compose logs mirrormaker2 | grep "LOG TRUNCATION DETECTED"

# Confirm topic reset was detected
docker compose logs mirrormaker2 | grep "TOPIC RESET DETECTED"

# Confirm recovery completed
docker compose logs mirrormaker2 | grep "Topic reset recovery complete"
```

---

## PHASE 8 — Pull Request and Documentation

### Step 8.1 — Git Workflow

Stage only the files you modified:

```bash
git add connect/mirror/src/main/java/org/apache/kafka/connect/mirror/MirrorSourceTask.java
git add connect/mirror/src/main/java/org/apache/kafka/connect/mirror/LogTruncationException.java

git commit -m "feat(mirror): add log truncation detection and topic reset recovery

- Add LogTruncationException: structured ConnectException subclass carrying
  topic, partition, last-replicated offset, and broker begin offset for
  complete operator diagnostics.
- MirrorSourceTask.checkForLogTruncation(): calls beginningOffsets() before
  each poll() cycle; throws LogTruncationException on any detected gap
  (fail-fast — irrecoverable data loss must not be silently ignored).
- MirrorSourceTask.detectTopicReset(): inspects leader epoch embedded in
  every polled ConsumerRecord; triggers handleTopicReset() on backward epoch.
- MirrorSourceTask.handleTopicReset(): seekToBeginning() + clear epoch state
  + log recovery — task continues without restart.
- MirrorSourceTask.poll(): wraps consumer.poll() in try/catch
  OffsetOutOfRangeException as fallback reset detection for the case where
  MM2 was fully paused across the reset event.

Fault model rationale:
  Truncation  -> fail-fast (irrecoverable; operator must investigate)
  Topic reset -> auto-recover (planned operational action; safe to resume)"

git push origin feat/mm2-fault-tolerance
```

Open a PR from `feat/mm2-fault-tolerance` into your fork's `v4.0.0` branch.

### Step 8.2 — README Sections (Required)

1. **Repository Links** — fork URL + PR URL
2. **Docker Hub Images** — image names and tags
3. **Setup** — `docker compose up -d`
4. **Running Tests** — `./run_challenge.sh`
5. **Log Analysis** — exact grep patterns from §7.3
6. **Design Rationale** — why fail-fast for truncation, why auto-recover for reset
7. **AI Usage** — tools used, prompts/queries used, how every output was verified and understood line-by-line

---

## PHASE 9 — Docker Hub Publishing

```bash
# Build and tag the MM2 image
docker build -t yourusername/kafka-mm2-enhanced:1.0 -f Dockerfile.mm2 .
docker push yourusername/kafka-mm2-enhanced:1.0

# Build and tag the producer image
docker build -t yourusername/commit-log-producer:1.0 ./producer
docker push yourusername/commit-log-producer:1.0
```

Update `docker-compose.yml` to reference the published images:
```yaml
mirrormaker2:
  image: yourusername/kafka-mm2-enhanced:1.0
producer:
  image: yourusername/commit-log-producer:1.0
```

---

## Summary: Ordered Execution Checklist

```
 1.  Fork apache/kafka, checkout v4.0.0, create branch feat/mm2-fault-tolerance
 2.  Read MirrorSourceTask.java in full — understand poll(), consumer usage,
     offset tracking, and existing exception handling before writing any code
 3.  Create LogTruncationException.java (new file, same package as MirrorSourceTask)
 4.  Add checkForLogTruncation() private method to MirrorSourceTask
 5.  Wire checkForLogTruncation() at the very top of poll()
 6.  Add lastSeenLeaderEpoch Map<TopicPartition, Integer> field to MirrorSourceTask
 7.  Add detectTopicReset() private method to MirrorSourceTask
 8.  Add handleTopicReset() private method to MirrorSourceTask
 9.  Wrap existing consumer.poll() in try/catch OffsetOutOfRangeException
10.  Wire detectTopicReset(records) call after the successful consumer.poll()
11.  Build modified jar: ./gradlew :connect:mirror:jar -x test
12.  Create producer/ Maven project with Event.java + CommitLogProducer.java
13.  Build producer fat JAR: mvn package -DskipTests (inside producer/)
14.  Write docker-compose.yml (primary-kafka, standby-kafka, mirrormaker2, producer)
15.  Write mm2.properties
16.  Write Dockerfile.mm2 and producer/Dockerfile
17.  Write run_challenge.sh with all 3 test scenarios
18.  Test all 3 scenarios manually end-to-end
19.  Build and push Docker images to Docker Hub
20.  Open PR on your fork with the commit message from Phase 8.1
21.  Write README.md covering all 7 sections from Phase 8.2
```

---

## Key Design Decisions — Quick Reference

| Decision | Choice | Reason |
|---|---|---|
| Truncation response | Fail-fast — throw `LogTruncationException` | Silent data loss corrupts DR state invisibly; a failed task is immediately operator-visible via Connect REST API |
| Reset response | Auto-recover — `seekToBeginning()` then continue | A topic reset is a planned operation; auto-recovery keeps DR in sync without manual task restart |
| Truncation check placement | Top of `poll()` before any record is fetched | Catches both startup-time and runtime gaps; prevents emitting any records from a corrupted offset window |
| Reset detection signal (primary) | Leader epoch regression in `ConsumerRecord` | Already embedded in every record — zero extra RPC; epoch resets only on partition recreation, not on normal operation |
| Reset detection signal (fallback) | `OffsetOutOfRangeException` wrapping `consumer.poll()` | Catches resets that occurred while MM2 was fully paused (no records to inspect for epoch change) |
| Truncation detection API | `consumer.beginningOffsets()` | Metadata RPC, not a fetch; broker-cached, ~1 ms latency; safe to call every poll cycle |
| Producer send mode | Synchronous `Future.get()` | Test tool needs confirmed delivery; throughput is not a concern; errors surface immediately |
| Producer bootstrap servers | `KAFKA_BOOTSTRAP_SERVERS` env var | Same Docker image works in any network configuration without rebuilding |
| MM2 build target | `:connect:mirror:jar -x test` | Only the changed module needs rebuilding; full Kafka build is unnecessary and slow |
| Consumer offset reset config | `earliest` | Ensures MM2 starts from offset 0 on first run; `latest` would silently skip pre-existing messages |
