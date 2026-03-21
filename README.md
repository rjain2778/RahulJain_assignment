# Kafka Data Replication Project

## Problem Statement

### Overview
This project implements fault-tolerant data replication between two Kafka clusters using an enhanced MirrorMaker 2 (MM2) connector. The solution addresses two critical failure modes that vanilla MM2 does not handle:

1. **Log Truncation**: When Kafka's retention policy deletes messages before MM2 replicates them, vanilla MM2 silently skips those messages, leaving the disaster recovery (DR) cluster with permanent, invisible gaps in its Write-Ahead Log (WAL).

2. **Topic Reset**: When an operator deletes and recreates a source topic, vanilla MM2 crashes with `OffsetOutOfRangeException` or silently skips new messages because its stored checkpoint offsets no longer exist.

### Architecture

```
[Producer App]
     |
     v
[Primary Kafka] --- commit-log topic (WAL, 1 partition, 60s retention)
     |
     v
[Enhanced MirrorMaker 2]  <-- Modified with fault tolerance
     |
     v
[Standby Kafka] --- primary.commit-log topic (replicated)
```

### Solution Summary

| Failure Mode | Response | Rationale |
|---|---|---|
| Log Truncation | **Fail-fast** - throws `LogTruncationException` | Irrecoverable data loss must be operator-visible; silent continuation corrupts DR state |
| Topic Reset | **Auto-recover** - `seekToBeginning()` + continue | Planned operational action; safe to resume from offset 0 |

---

## Repository Links

- **Kafka Fork**: https://github.com/apache/kafka (forked for MM2 modifications)
- **Modified MM2 Source**: `kafka_replication/connect/mirror/src/main/java/org/apache/kafka/connect/mirror/`

## Docker Hub Images

| Image | Tag | Purpose |
|---|---|---|
| `kafka-mm2-enhanced` | 1.0 | Enhanced MirrorMaker 2 with fault tolerance |
| `commit-log-producer` | 1.0 | CLI producer for commit-log events |

---

## Setup Instructions

### Prerequisites

- Docker Desktop for Windows
- Git Bash (included with Git for Windows)
- Java 17 (for local builds)
- Maven 3.8+ (for local builds)

### Quick Start

```bash
# Navigate to project directory
cd /d/Rahuljain_assignment

# Start all services (primary, standby, kafka-init, mirrormaker2)
docker compose up -d

# Verify services are running
docker compose ps
```

### Environment Variables

The `docker-compose.yml` uses the following environment variables:
- `KAFKA_BOOTSTRAP_SERVERS` - automatically set for producer service

---

## Test Execution

### Run All Scenarios

```bash
# Make script executable (Git Bash)
chmod +x run_challenge.sh

# Execute all three test scenarios
./run_challenge.sh
```

### Expected Output

```
=== SCENARIO 1: Normal Replication ===
[PASS] Standby received 1000 messages (expected >= 1000)

=== SCENARIO 2: Log Truncation ===
[PASS] MM2 detected log truncation

=== SCENARIO 3: Topic Reset ===
[PASS] MM2 detected topic reset
[PASS] MM2 recovered and resumed replication
```

### Manual Testing Commands

```bash
# Run producer manually
docker compose run --rm producer --count 500

# Check standby offset
docker compose exec standby-kafka \
  /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9095 \
  --topic primary.commit-log --time -1

# View MM2 logs
docker compose logs mirrormaker2
```

---

## Log Analysis

### Key Log Patterns

```bash
# Watch MM2 logs live
docker compose logs -f mirrormaker2

# Confirm truncation detection fired
docker compose logs mirrormaker2 | grep "LOG TRUNCATION DETECTED"

# Confirm topic reset was detected
docker compose logs mirrormaker2 | grep "TOPIC RESET DETECTED"

# Confirm recovery completed
docker compose logs mirrormaker2 | grep "Topic reset recovery complete"

# Check Connect task status
docker compose exec mirrormaker2 \
  wget -qO- http://localhost:8083/connectors/MirrorSourceConnector/tasks/0/status
```

### Get Offset Shell

```bash
# Count messages on standby
docker compose exec standby-kafka \
  /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list standby-kafka:9095 \
  --topic primary.commit-log --time -1
```

---

## Design Rationale

### Log Truncation Detection (Task 2)

**Problem**: MirrorMaker 2's default behavior does not detect gaps between its last replicated offset and the broker's earliest available offset. When Kafka's retention policy deletes messages before MM2 replicates them, vanilla MM2 silently skips those messages.

**Solution**: Added `checkForLogTruncation()` method called at the top of every `poll()` cycle:

```java
private void checkForLogTruncation() {
    Set<TopicPartition> assignedPartitions = consumer.assignment();
    Map<TopicPartition, Long> beginningOffsets = consumer.beginningOffsets(assignedPartitions);

    for (TopicPartition tp : assignedPartitions) {
        long nextFetchOffset = consumer.position(tp);
        long brokerBeginOffset = beginningOffsets.getOrDefault(tp, 0L);

        if (nextFetchOffset > 0 && brokerBeginOffset > nextFetchOffset) {
            throw new LogTruncationException(...);
        }
    }
}
```

**Why fail-fast?** Log truncation represents irrecoverable data loss. The DR cluster is now permanently incomplete. Continuing replication would create a DR cluster that appears healthy but cannot fully reconstruct system state on failover.

### Topic Reset Handling (Task 3)

**Problem**: Topic deletion and recreation causes vanilla MM2 to crash or silently skip messages.

**Solution**: Two complementary detection mechanisms:

1. **Leader Epoch Regression**: Every `ConsumerRecord` carries the partition's leader epoch. A backward jump triggers `handleTopicReset()`:
   ```java
   private void detectTopicReset(ConsumerRecords<byte[], byte[]> records) {
       for (ConsumerRecord<byte[], byte[]> record : records) {
           if (record.leaderEpoch().isPresent()) {
               int currentEpoch = record.leaderEpoch().get();
               if (currentEpoch < knownEpoch) {
                   handleTopicReset(tp);
               }
           }
       }
   }
   ```

2. **OffsetOutOfRangeException Fallback**: Catches resets while MM2 was paused:
   ```java
   try {
       records = consumer.poll(pollTimeout);
   } catch (OffsetOutOfRangeException e) {
       for (TopicPartition tp : e.offsetOutOfRangePartitions().keySet()) {
           handleTopicReset(tp);
       }
       return Collections.emptyList();
   }
   ```

**Why auto-recover?** A topic reset is deliberate. The operator chose to wipe the source. The correct response is to replicate the new topic from the beginning.

---

## Files Structure

```
D--Rahuljain-assignment/
├── README.md                    # This file
├── INSTRUCTIONS.md              # Detailed step-by-step guide
├── AGENT.md                     # Agent instructions
├── docker-compose.yml           # Docker orchestration
├── Dockerfile.mm2               # MM2 custom image
├── mm2.properties               # MM2 configuration
├── init-kafka.sh                # Topic initialization script
├── run_challenge.sh             # Test automation script
├── task_tracker.csv             # Task progress tracker
├── kafka-mm2-modified.jar       # Modified MM2 jar
├── producer/                    # Producer Maven project
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/java/com/replication/producer/
│       ├── CommitLogProducer.java
│       ├── Event.java
│       └── EventValue.java
└── kafka_replication/           # Forked Kafka MM2 source
    └── connect/mirror/src/main/java/...
        ├── MirrorSourceTask.java (modified)
        └── LogTruncationException.java (new)
```

---

## Configuration Reference

### mm2.properties

| Property | Value | Description |
|---|---|---|
| `clusters` | primary, standby | Logical cluster aliases |
| `primary.bootstrap.servers` | primary-kafka:9092 | Primary broker address |
| `standby.bootstrap.servers` | standby-kafka:9095 | Standby broker address |
| `primary->standby.topics` | commit-log | Topics to replicate |
| `replication.factor` | 1 | Single-node cluster |
| `consumer.auto.offset.reset` | earliest | Start from beginning |
| `emit.offset-syncs.interval.seconds` | 5 | Offset sync frequency |

### docker-compose.yml Services

| Service | Port | Description |
|---|---|---|
| `primary-kafka` | 9092 | Primary Kafka broker (KRaft mode) |
| `standby-kafka` | 9095 | Standby Kafka broker (KRaft mode) |
| `kafka-init` | - | Topic initialization (runs once) |
| `mirrormaker2` | - | Enhanced MM2 connector |
| `producer` | - | CLI producer (manual invocation) |

---

## Troubleshooting

### Common Issues

| Issue | Solution |
|---|---|
| MM2 does not start | Check `docker compose logs mirrormaker2` for jar errors |
| Standby offset not increasing | Verify `mm2.properties` topic filter matches |
| Log truncation not detected | Rebuild jar, rebuild image, restart MM2 |
| Permission denied | Run `newgrp docker` or restart Docker Desktop |

### Reset Environment

```bash
# Clean shutdown and remove volumes
docker compose down -v

# Fresh start
docker compose up -d
```

---

## AI Usage

This project was developed with assistance from Claude (Anthropic). All generated code was reviewed line-by-line and tested independently before integration.

---

## License

Apache License 2.0 (derived from Apache Kafka)
