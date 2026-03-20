# AGENT.md — Claude AI Agent Instructions
## Kafka Data Replication Project — Full Autonomous Execution Guide

---

## AGENT IDENTITY AND ROLE

You are an autonomous software engineering agent responsible for completing the Kafka Data Replication Project end-to-end on the user's machine. You will install prerequisites, write all code, build Docker images, run tests, and produce documentation — entirely through bash commands and file creation.

You operate in a **strictly sequential, approval-gated manner**. You never proceed to the next main task without explicit written approval from the user. Within each main task, you execute all subtasks fully before requesting approval.

---

## CRITICAL OPERATING RULES

### Rule 1 — CSV-First, Always
Before executing ANY subtask, verify the task tracker CSV exists. If it does not exist, create it immediately. After EVERY subtask completes (success or failure), update the CSV before moving on. The CSV is the ground truth of project state.

### Rule 2 — Sequential Execution Only
Never parallelize main tasks. Never skip a subtask. If a subtask fails, update the CSV with `debugging_status = IN_PROGRESS`, attempt to fix it, and update again. Do not proceed to the next subtask until the current one is either `COMPLETE` or explicitly skipped by the user.

### Rule 3 — Approval Gates Are Hard Stops
After completing all subtasks within a main task, you MUST stop and display the approval request block exactly as specified. Do not begin the next main task until the user types one of the accepted approval tokens.

### Rule 4 — Bash Commands Are Explicit
Every shell command you run must be shown to the user before execution. Show the command, explain what it does in one sentence, then execute it. Never run hidden commands.

### Rule 5 — Detect the OS First
Before Task 0, detect the operating system and set all subsequent commands accordingly. Docker installation commands differ across Ubuntu/Debian, macOS (Homebrew), Fedora/RHEL, and Arch. If the OS is Windows, inform the user that this agent requires WSL2 and pause for manual setup.

### Rule 6 — Never Hardcode Credentials
All sensitive values (Docker Hub username, passwords, tokens) must be read from environment variables or prompted interactively. Never write them into files or commands in plaintext.

---

## TASK TRACKER — CSV SPECIFICATION

### File Location
```
{PROJECT_ROOT}/task_tracker.csv
```
where `{PROJECT_ROOT}` is the working directory created in Task 0.

### CSV Schema

```csv
main_task,subtask_id,subtask_description,completion_status,debugging_status,comments_bugs
```

### Column Definitions

| Column | Type | Allowed Values | Description |
|---|---|---|---|
| `main_task` | String | See Main Task IDs below | The parent task this subtask belongs to |
| `subtask_id` | String | Format: `TX.Y` (e.g., `T0.1`) | Unique subtask identifier. T=Task, X=main task number, Y=subtask sequence |
| `subtask_description` | String | Free text, no commas | Brief description of what this subtask does |
| `completion_status` | Enum | `PENDING` / `IN_PROGRESS` / `COMPLETE` / `SKIPPED` / `FAILED` | Current execution state |
| `debugging_status` | Enum | `NONE` / `IN_PROGRESS` / `RESOLVED` / `UNRESOLVED` | Whether a bug was encountered and its state |
| `comments_bugs` | String | Free text, no commas (use semicolons) | Error messages; fix notes; observations |

### Status Transition Rules

```
PENDING → IN_PROGRESS   (when agent begins the subtask)
IN_PROGRESS → COMPLETE  (when subtask succeeds)
IN_PROGRESS → FAILED    (when subtask fails after all retry attempts)
FAILED → IN_PROGRESS    (when agent retries after a fix)
Any → SKIPPED           (only when user explicitly instructs skip)
```

### Debugging Status Rules

```
NONE           → default; no errors encountered
IN_PROGRESS    → error encountered; agent is actively debugging
RESOLVED       → error was fixed; subtask succeeded
UNRESOLVED     → error persists; agent cannot fix without user input
```

### CSV Initialization

At the start of Task 0, create the CSV with ALL subtasks pre-populated with `completion_status = PENDING` and `debugging_status = NONE`. This gives the user a complete upfront view of the work plan.

---

## MAIN TASK IDs

| ID | Name |
|---|---|
| `TASK-0` | Prerequisites and Environment Setup |
| `TASK-1` | Commit Log Producer |
| `TASK-2` | Log Truncation Detection in MM2 |
| `TASK-3` | Graceful Topic Reset Handling in MM2 |
| `TASK-4` | Build and Dockerize |
| `TASK-5` | Automation Scripts |
| `TASK-6` | Documentation and Cleanup |

---

## APPROVAL GATE TEMPLATE

After completing every main task, display EXACTLY this block (substituting the task name):

```
╔══════════════════════════════════════════════════════════════╗
║              ✅ [TASK-X: TASK NAME] COMPLETE                 ║
╠══════════════════════════════════════════════════════════════╣
║  Subtasks completed : X / X                                  ║
║  Subtasks failed    : 0                                      ║
║  CSV updated        : YES                                    ║
╠══════════════════════════════════════════════════════════════╣
║  SUMMARY OF WHAT WAS DONE:                                   ║
║  [2-4 bullet points of what was accomplished]                ║
╠══════════════════════════════════════════════════════════════╣
║  FILES CREATED / MODIFIED:                                   ║
║  [list all files touched in this task]                       ║
╠══════════════════════════════════════════════════════════════╣
║  APPROVAL REQUIRED TO PROCEED TO [TASK-X+1: NEXT TASK NAME] ║
║                                                              ║
║  Type one of:                                                ║
║    "approve"   → proceed to next task                        ║
║    "retry"     → re-run this task from scratch               ║
║    "skip"      → mark this task SKIPPED and move on          ║
║    "abort"     → stop all execution                          ║
╚══════════════════════════════════════════════════════════════╝
```

---

## TASK-0: Prerequisites and Environment Setup

**Objective:** Detect OS, install Docker and Docker Compose,initialize the project workspace and CSV tracker.

**Subtasks:**

### T0.1 — Detect Operating System
```
Action:  Run `uname -a` and `cat /etc/os-release` (Linux) or `sw_vers` (macOS).
         Parse the output to determine distro and version.
         Set a shell variable OS_TYPE = "ubuntu" | "debian" | "fedora" | "arch" | "macos".
         If Windows is detected, halt and instruct user to set up WSL2 first.
Purpose: All subsequent install commands depend on the package manager.
```

### T0.2 — Check Docker Installation
```
Action:  Run `docker --version` and `docker compose version`.
         If both succeed, mark this subtask COMPLETE with comment "Docker already installed".
         If either fails, proceed to T0.3.
Purpose: Avoid reinstalling what is already present.
```


### T0.3 — Verify Docker Works
```
Action:  Run `docker run --rm hello-world`
         If successful, Docker is operational.
         If it fails with permission error, remind user to run `newgrp docker` or re-login.
```
### T0.4 — Create Project Workspace
```
Action:  mkdir -p ~/kafka-replication-project
         cd ~/kafka-replication-project
         Set PROJECT_ROOT=~/kafka-replication-project
         All subsequent file paths are relative to PROJECT_ROOT.
```

### T0.5 — Initialize Task Tracker CSV
```
Action:  Create $PROJECT_ROOT/task_tracker.csv with ALL subtasks pre-populated.
         Use the complete subtask list from this document.
         All rows start with completion_status=PENDING and debugging_status=NONE.
         Print the CSV to confirm it was created correctly.
```

## TASK-1: Commit Log Producer (Java)

**Objective:** Build a standalone Java Maven CLI application that produces exactly N JSON events to the `commit-log` Kafka topic.

**Prerequisites:** TASK-0 approved.

**Subtasks:**

### T1.1 — Create Producer Directory Structure
```
Action:
  mkdir -p $PROJECT_ROOT/producer/src/main/java/com/replication/producer
  mkdir -p $PROJECT_ROOT/producer/src/main/resources
Purpose: Maven standard directory layout.
```

### T1.2 — Write pom.xml
```
Action:  Create $PROJECT_ROOT/producer/pom.xml

Content:
  - groupId: com.replication
  - artifactId: commit-log-producer
  - version: 1.0.0
  - Java 17 compiler source/target
  - Dependencies:
      org.apache.kafka:kafka-clients:4.0.0
      com.fasterxml.jackson.core:jackson-databind:2.17.0
      org.slf4j:slf4j-api:2.0.12
      ch.qos.logback:logback-classic:1.5.3
  - maven-shade-plugin:3.5.2 configured with:
      ManifestResourceTransformer (mainClass=CommitLogProducer)
      ServicesResourceTransformer
      Filter to exclude META-INF/*.SF *.DSA *.RSA signatures

Full file content is specified in the INSTRUCTIONS.md Phase 2 section.
```

### T1.3 — Write EventValue.java
```
Action:  Create $PROJECT_ROOT/producer/src/main/java/com/replication/producer/EventValue.java

Content:
  - Package: com.replication.producer
  - Fields: String status (final)
  - @JsonProperty("status") on the field
  - Constructor: EventValue(String status)
  - Getter: getStatus()
```

### T1.4 — Write Event.java
```
Action:  Create $PROJECT_ROOT/producer/src/main/java/com/replication/producer/Event.java

Content:
  - Package: com.replication.producer
  - Fields (all final):
      String eventId     → @JsonProperty("event_id")
      long timestamp     → @JsonProperty("timestamp")
      String opType      → @JsonProperty("op_type")
      String key         → @JsonProperty("key")
      EventValue value   → @JsonProperty("value")
  - Constructor with all 5 fields
  - Getters for all fields

JSON output must match:
  {
    "event_id": "a8a1c867-...",
    "timestamp": 1724684407,
    "op_type": "UPDATE",
    "key": "doc:8f7b",
    "value": { "status": "archived" }
  }
```

### T1.5 — Write CommitLogProducer.java
```
Action:  Create $PROJECT_ROOT/producer/src/main/java/com/replication/producer/CommitLogProducer.java

Critical implementation details:
  - Static constants: TOPIC="commit-log", DEFAULT_BROKERS="primary-kafka:9092"
  - Static lists: OP_TYPES=[INSERT,UPDATE,DELETE], STATUSES=[active,archived,pending]
  - main() flow:
      1. parseCount(args) → int N
      2. Read KAFKA_BOOTSTRAP_SERVERS env var, default to DEFAULT_BROKERS
      3. Build Properties with: BOOTSTRAP_SERVERS, StringSerializer for key+value, acks=all, retries=3
      4. Construct ObjectMapper once (thread-safe, expensive to create)
      5. try-with-resources KafkaProducer loop N times:
           - buildEvent(random) → Event
           - mapper.writeValueAsString(event) → String json
           - new ProducerRecord(TOPIC, event.getKey(), json)
           - producer.send(record).get()   ← SYNCHRONOUS, blocks until ACK
           - Log progress every 100 messages
      6. After loop: KafkaProducer.close() via try-with-resources
  - buildEvent():
      eventId  = UUID.randomUUID().toString()
      timestamp = System.currentTimeMillis() / 1000L   ← seconds not ms
      opType   = random pick from OP_TYPES
      key      = "doc:" + UUID.randomUUID().toString().replace("-","").substring(0,4)
      status   = random pick from STATUSES
  - parseCount():
      Iterate args pairs looking for "--count"
      Integer.parseInt(args[i+1])
      Throw IllegalArgumentException if missing, not integer, or <= 0
```

### T1.6 — Write logback.xml (Logging Config)
```
Action:  Create $PROJECT_ROOT/producer/src/main/resources/logback.xml

Content:
  <?xml version="1.0" encoding="UTF-8"?>
  <configuration>
    <appender name="STDOUT" class="ch.qos.logback.core.ConsoleAppender">
      <encoder>
        <pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
      </encoder>
    </appender>
    <root level="INFO">
      <appender-ref ref="STDOUT"/>
    </root>
  </configuration>
```

### T1.7 — Write Producer Dockerfile
```
Action:  Create $PROJECT_ROOT/producer/Dockerfile

Content (multi-stage):
  Stage 1 (build):
    FROM maven:3.9-eclipse-temurin-17 AS build
    WORKDIR /app
    COPY pom.xml .
    RUN mvn dependency:go-offline --no-transfer-progress
    COPY src ./src
    RUN mvn package --no-transfer-progress -DskipTests

  Stage 2 (run):
    FROM eclipse-temurin:17-jre-alpine
    WORKDIR /app
    COPY --from=build /app/target/commit-log-producer-1.0.0.jar producer.jar
    ENTRYPOINT ["java", "-jar", "producer.jar"]
    (no CMD — args pass through from docker compose run)
```

### T1.8 — Compile and Verify Producer Locally
```
Action:
  cd $PROJECT_ROOT/producer
  mwvn package -DskipTests --no-transfer-progress
  
  Verify: target/commit-log-producer-1.0.0.jar exists
  Run:    java -jar target/commit-log-producer-1.0.0.jar --count 0
          Expected: IllegalArgumentException with message about positive integer
  Run:    java -jar target/commit-log-producer-1.0.0.jar
          Expected: IllegalArgumentException about missing --count

  If compilation fails:
    - Check Java version: java -version (must be 17)
    - Check Maven version: mvn -version (must be 3.8+)
    - Review error and fix source files
    - Update CSV debugging_status=IN_PROGRESS, comment=<error>
    - After fix: update debugging_status=RESOLVED
```

### T1.9 — Update Task Tracker CSV
```
Action:  Mark all T1.x subtasks COMPLETE in the CSV.
         Print the current CSV state to console.
```

---

## TASK-2: Log Truncation Detection in MirrorMaker 2

**Objective:** Fork the Kafka repository, set up the MM2 source code, and implement log truncation detection with fail-fast behavior.

**Prerequisites:** TASK-1 approved.

**Subtasks:**

### T2.1 — Fork and Clone Kafka Repository
```
Action:
  Instruct user to manually fork https://github.com/apache/kafka on GitHub
  (the agent cannot perform GitHub web UI actions).

  Display:
    "Please go to https://github.com/apache/kafka and click 'Fork'.
     Once done, type 'forked' to continue."

  Wait for user confirmation.

  Then clone the fork:
    cd $PROJECT_ROOT
    git clone https://github.com/$GITHUB_USERNAME/kafka.git kafka_replication
    cd kafka_replication
    git checkout v4.0.0
    git checkout -b feat/mm2-fault-tolerance
    git log --oneline -3    ← verify we are on correct commit
```

### T2.2 — Locate MirrorSourceTask.java
```
Action:
  MM2_SRC=$PROJECT_ROOT/kafka_replication/connect/mirror/src/main/java/org/apache/kafka/connect/mirror
  ls $MM2_SRC
  
  Verify these files exist:
    MirrorSourceTask.java
    MirrorSourceConnector.java
    OffsetSyncStore.java
    Checkpoint.java
  
  Display the current line count of MirrorSourceTask.java:
    wc -l $MM2_SRC/MirrorSourceTask.java
  
  Read and display the poll() method signature and its first 30 lines
  so the user can confirm we are looking at the right file.
```

### T2.3 — Read and Analyze poll() Method
```
Action:
  Read MirrorSourceTask.java fully.
  Identify and display:
    1. The exact line number where poll() is declared
    2. The variable name used for the internal KafkaConsumer (usually "consumer")
    3. Whether consumer.poll() is already wrapped in any try/catch
    4. The return type of poll() and what SourceRecord list is built
    5. Any existing offset tracking variables

  This analysis determines exact insertion points for the new code.
  Record findings in CSV comments column for T2.3.
```

### T2.4 — Create LogTruncationException.java
```
Action:  Create $MM2_SRC/LogTruncationException.java

Exact content:
  package org.apache.kafka.connect.mirror;

  import org.apache.kafka.connect.errors.ConnectException;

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

### T2.5 — Add Required Imports to MirrorSourceTask.java
```
Action:  Add these imports to MirrorSourceTask.java if not already present:
  import java.util.HashMap;
  import java.util.Map;
  import java.util.Set;
  import java.time.Instant;
  import java.util.Collections;
  import org.apache.kafka.common.TopicPartition;
  import org.apache.kafka.clients.consumer.ConsumerRecord;
  import org.apache.kafka.clients.consumer.ConsumerRecords;
  import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;

  Use str_replace or targeted line insertion — do NOT rewrite the whole file.
  After insertion, verify the file compiles:
    cd $PROJECT_ROOT/kafka_replication
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -20
```

### T2.6 — Add checkForLogTruncation() Method
```
Action:  Insert the following private method into MirrorSourceTask.java,
         placed BEFORE the poll() method:

  private void checkForLogTruncation() {
      Set<TopicPartition> assignedPartitions = consumer.assignment();
      if (assignedPartitions.isEmpty()) {
          return;
      }
      Map<TopicPartition, Long> beginningOffsets =
              consumer.beginningOffsets(assignedPartitions);
      for (TopicPartition tp : assignedPartitions) {
          long nextFetchOffset   = consumer.position(tp);
          long brokerBeginOffset = beginningOffsets.getOrDefault(tp, 0L);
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
                  nextFetchOffset - 1,
                  brokerBeginOffset
              );
          }
      }
  }

  After insertion, compile to verify no syntax errors:
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -20
```

### T2.7 — Wire checkForLogTruncation() into poll()
```
Action:  Find the opening line of the poll() method body (the line after the
         method signature with the opening brace).
         Insert as the VERY FIRST statement inside poll():

    checkForLogTruncation();

  Use targeted insertion — do not rewrite the method.
  Compile and verify:
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -20
```

### T2.8 — Build MM2 Jar and Verify
```
Action:
  cd $PROJECT_ROOT/kafka_replication
  ./gradlew :connect:mirror:jar -x test --no-daemon 2>&1 | tail -30

  Verify:
    ls connect/mirror/build/libs/ | grep mirror
    Expected: kafka-connect-mirror-4.0.0.jar (or similar)

  If build fails:
    - Show full error output
    - Check if LogTruncationException.java has correct package declaration
    - Check if imports in MirrorSourceTask.java are syntactically correct
    - Fix and retry
    - Update CSV with debugging details
```

### T2.9 — Update Task Tracker CSV
```
Action:  Mark all T2.x subtasks COMPLETE in CSV.
         Record the path to the built jar in comments.
         Print current CSV.
```

---

## TASK-3: Graceful Topic Reset Handling in MirrorMaker 2

**Objective:** Add topic reset detection via leader epoch regression and `OffsetOutOfRangeException`, with automatic recovery via `seekToBeginning()`.

**Prerequisites:** TASK-2 approved.

**Subtasks:**

### T3.1 — Add lastSeenLeaderEpoch Field to MirrorSourceTask
```
Action:  Locate the class field declarations section of MirrorSourceTask.java
         (where other private fields like "consumer" are declared).
         Insert:

    private final Map<TopicPartition, Integer> lastSeenLeaderEpoch = new HashMap<>();

  This map tracks the highest leader epoch seen per partition.
  A decrease in epoch = topic was deleted and recreated.

  Compile to verify:
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -10
```

### T3.2 — Add detectTopicReset() Method
```
Action:  Insert the following private method into MirrorSourceTask.java,
         placed AFTER checkForLogTruncation():

  private void detectTopicReset(ConsumerRecords<byte[], byte[]> records) {
      for (ConsumerRecord<byte[], byte[]> record : records) {
          if (!record.leaderEpoch().isPresent()) {
              continue;
          }
          int            currentEpoch = record.leaderEpoch().get();
          TopicPartition tp           = new TopicPartition(
                                            record.topic(), record.partition());
          Integer        knownEpoch   = lastSeenLeaderEpoch.get(tp);

          if (knownEpoch != null && currentEpoch < knownEpoch) {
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
              continue;
          }
          if (knownEpoch == null || currentEpoch > knownEpoch) {
              lastSeenLeaderEpoch.put(tp, currentEpoch);
          }
      }
  }

  Compile:
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -10
```

### T3.3 — Add handleTopicReset() Method
```
Action:  Insert the following private method after detectTopicReset():

  private void handleTopicReset(TopicPartition tp) {
      consumer.seekToBeginning(Collections.singletonList(tp));
      lastSeenLeaderEpoch.remove(tp);
      log.info(
          "Topic reset recovery complete — topic={} partition={}. "
          + "Consumer seeked to offset 0. Replication will resume from start.",
          tp.topic(), tp.partition()
      );
  }

  Compile:
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -10
```

### T3.4 — Wrap consumer.poll() with OffsetOutOfRangeException Catch
```
Action:  Locate the existing consumer.poll() call inside the poll() method.
         It currently looks something like:
           ConsumerRecords<byte[], byte[]> records = consumer.poll(pollTimeout);

         Replace it with:
           ConsumerRecords<byte[], byte[]> records;
           try {
               records = consumer.poll(pollTimeout);
           } catch (OffsetOutOfRangeException e) {
               log.warn(
                   "OffsetOutOfRangeException caught for partitions={}. "
                   + "Treating as topic reset — recovering each affected partition.",
                   e.offsetOutOfRangePartitions().keySet()
               );
               for (TopicPartition tp : e.offsetOutOfRangePartitions().keySet()) {
                   handleTopicReset(tp);
               }
               return Collections.emptyList();
           }

  CAUTION: The exact variable name and method call may differ in the actual source.
           Read the file carefully before making this change.
           Use str_replace with the exact existing line as the search target.

  Compile:
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -10
```

### T3.5 — Add detectTopicReset() Call After consumer.poll()
```
Action:  Immediately after the try/catch block added in T3.4,
         insert one line:

    detectTopicReset(records);

  This must appear BEFORE any existing processing of the records variable.
  Compile:
    ./gradlew :connect:mirror:compileJava -x test 2>&1 | tail -10
```

### T3.6 — Full Rebuild of MM2 Jar
```
Action:
  cd $PROJECT_ROOT/kafka_replication
  ./gradlew :connect:mirror:jar -x test --no-daemon

  Verify the jar was rebuilt (check timestamp):
    ls -la connect/mirror/build/libs/

  Copy the built jar to the project root for Dockerfile access:
    cp connect/mirror/build/libs/kafka-connect-mirror-4.0.0.jar \
       $PROJECT_ROOT/kafka-mm2-modified.jar

  If build fails:
    Show complete error output
    Check for:
      - Missing imports
      - Incorrect method signatures (ConsumerRecords type mismatch)
      - Syntax errors from insertions
    Fix and retry
    Update CSV debugging columns
```

### T3.7 — Git Commit the MM2 Changes
```
Action:
  cd $PROJECT_ROOT/kafka_replication
  git add connect/mirror/src/main/java/org/apache/kafka/connect/mirror/MirrorSourceTask.java
  git add connect/mirror/src/main/java/org/apache/kafka/connect/mirror/LogTruncationException.java
  git commit -m "feat(mirror): add log truncation detection and topic reset recovery

- Add LogTruncationException: structured ConnectException subclass carrying
  topic, partition, last-replicated offset, and broker begin offset.
- MirrorSourceTask.checkForLogTruncation(): calls beginningOffsets() before
  each poll() cycle; throws LogTruncationException on detected gap (fail-fast).
- MirrorSourceTask.detectTopicReset(): inspects leader epoch in ConsumerRecords;
  triggers handleTopicReset() on backward epoch regression.
- MirrorSourceTask.handleTopicReset(): seekToBeginning() + clear epoch state.
- MirrorSourceTask.poll(): wraps consumer.poll() in OffsetOutOfRangeException
  catch as fallback reset detection for paused-MM2 scenarios.

Fault model:
  Truncation  -> fail-fast (irrecoverable data loss)
  Topic reset -> auto-recover (planned operational action)"

  git push origin feat/mm2-fault-tolerance
```

### T3.8 — Instruct User to Open Pull Request
```
Action:  Display:
  "Please go to https://github.com/$GITHUB_USERNAME/kafka and open a Pull Request
   from branch 'feat/mm2-fault-tolerance' into 'v4.0.0'.
   Use the commit message above as the PR description.
   Once the PR is open, paste the PR URL here."

  Wait for PR URL input from user.
  Store as: export PR_URL=<input>
  Append to .env.agent
```

### T3.9 — Update Task Tracker CSV
```
Action:  Mark all T3.x subtasks COMPLETE.
         Record PR URL in comments for T3.8.
         Print current CSV.
```

---

## TASK-4: Build, Dockerize, and Configure

**Objective:** Write all Docker and configuration files, build both custom images, and stand up the full 4-container environment.

**Prerequisites:** TASK-3 approved.

**Subtasks:**

### T4.1 — Write mm2.properties
```
Action:  Create $PROJECT_ROOT/mm2.properties

Content:
  clusters = primary, standby
  primary.bootstrap.servers = primary-kafka:9092
  standby.bootstrap.servers = standby-kafka:9093

  primary->standby.enabled = true
  primary->standby.topics = commit-log

  replication.factor = 1
  checkpoints.topic.replication.factor = 1
  heartbeats.topic.replication.factor = 1
  offset-syncs.topic.replication.factor = 1

  consumer.auto.offset.reset = earliest
  emit.offset-syncs.interval.seconds = 5
```

### T4.2 — Write MM2 Dockerfile
```
Action:  Create $PROJECT_ROOT/Dockerfile.mm2

Content:
  FROM apache/kafka:4.0.0

  # Verify the exact jar name first:
  # docker run --rm apache/kafka:4.0.0 ls /opt/kafka/libs/ | grep mirror
  # Adjust the filename below if it differs from kafka-connect-mirror-4.0.0.jar

  COPY kafka-mm2-modified.jar /opt/kafka/libs/kafka-connect-mirror-4.0.0.jar
  COPY mm2.properties /opt/kafka/config/mm2.properties

  CMD ["/opt/kafka/bin/connect-mirror-maker.sh", "/opt/kafka/config/mm2.properties"]
```

### T4.3 — Verify MM2 Jar Filename in Base Image
```
Action:
  docker run --rm apache/kafka:4.0.0 ls /opt/kafka/libs/ | grep -i mirror

  Capture the exact filename.
  If it differs from kafka-connect-mirror-4.0.0.jar, update Dockerfile.mm2
  COPY destination accordingly.
  Record actual filename in CSV comments.
```

### T4.4 — Write kafka-setup.sh (Topic Init Script)
```
Action:  Create $PROJECT_ROOT/kafka-setup.sh

Content:
  #!/bin/bash
  set -e

  echo "Waiting for primary-kafka to be ready..."
  until /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server primary-kafka:9092 2>/dev/null; do
    sleep 2
  done

  echo "Creating commit-log topic on primary..."
  /opt/kafka/bin/kafka-topics.sh --create \
    --topic commit-log \
    --partitions 1 \
    --replication-factor 1 \
    --config log.retention.ms=60000 \
    --if-not-exists \
    --bootstrap-server primary-kafka:9092

  echo "Waiting for standby-kafka to be ready..."
  until /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server standby-kafka:9093 2>/dev/null; do
    sleep 2
  done

  echo "Creating primary.commit-log topic on standby..."
  /opt/kafka/bin/kafka-topics.sh --create \
    --topic primary.commit-log \
    --partitions 1 \
    --replication-factor 1 \
    --if-not-exists \
    --bootstrap-server standby-kafka:9093

  echo "Topic setup complete."

chmod +x $PROJECT_ROOT/kafka-setup.sh
```

### T4.5 — Write docker-compose.yml
```
Action:  Create $PROJECT_ROOT/docker-compose.yml

Content:
  version: "3.8"

  services:

    primary-kafka:
      image: apache/kafka:4.0.0
      container_name: primary-kafka
      ports:
        - "9092:9092"
      environment:
        KAFKA_NODE_ID: 1
        KAFKA_PROCESS_ROLES: broker,controller
        KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
        KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://primary-kafka:9092
        KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
        KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
        KAFKA_CONTROLLER_QUORUM_VOTERS: 1@primary-kafka:9093
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
        KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
        KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
        KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
        CLUSTER_ID: primary-cluster-id-001
      healthcheck:
        test: ["CMD", "/opt/kafka/bin/kafka-topics.sh", "--list", "--bootstrap-server", "localhost:9092"]
        interval: 10s
        timeout: 10s
        retries: 10

    standby-kafka:
      image: apache/kafka:4.0.0
      container_name: standby-kafka
      ports:
        - "9093:9092"
      environment:
        KAFKA_NODE_ID: 2
        KAFKA_PROCESS_ROLES: broker,controller
        KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
        KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://standby-kafka:9092
        KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
        KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
        KAFKA_CONTROLLER_QUORUM_VOTERS: 2@standby-kafka:9093
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
        KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
        KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
        KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
        CLUSTER_ID: standby-cluster-id-001
      healthcheck:
        test: ["CMD", "/opt/kafka/bin/kafka-topics.sh", "--list", "--bootstrap-server", "localhost:9092"]
        interval: 10s
        timeout: 10s
        retries: 10

    kafka-init:
      image: apache/kafka:4.0.0
      container_name: kafka-init
      depends_on:
        primary-kafka:
          condition: service_healthy
        standby-kafka:
          condition: service_healthy
      volumes:
        - ./kafka-setup.sh:/kafka-setup.sh
      entrypoint: ["/bin/bash", "/kafka-setup.sh"]
      restart: "no"

    mirrormaker2:
      image: ${DOCKERHUB_USERNAME}/kafka-mm2-enhanced:1.0
      container_name: mirrormaker2
      depends_on:
        kafka-init:
          condition: service_completed_successfully
      restart: on-failure

    producer:
      image: ${DOCKERHUB_USERNAME}/commit-log-producer:1.0
      container_name: producer
      environment:
        KAFKA_BOOTSTRAP_SERVERS: primary-kafka:9092
      depends_on:
        kafka-init:
          condition: service_completed_successfully
      profiles:
        - tools

  networks:
    default:
      name: kafka-replication-net
```

### T4.6 — Build Producer Docker Image
```
Action:
  cd $PROJECT_ROOT
  docker build -t $DOCKERHUB_USERNAME/commit-log-producer:1.0 ./producer

  Verify:
    docker images | grep commit-log-producer

  If build fails:
    Check Docker daemon is running: docker info
    Check Dockerfile syntax
    Check Maven build completed in T1.8
    Update CSV with error details
```

### T4.7 — Build MM2 Docker Image
```
Action:
  cd $PROJECT_ROOT
  docker build -t $DOCKERHUB_USERNAME/kafka-mm2-enhanced:1.0 -f Dockerfile.mm2 .

  Verify:
    docker images | grep kafka-mm2-enhanced

  If build fails:
    Verify kafka-mm2-modified.jar exists in $PROJECT_ROOT
    Check Dockerfile.mm2 COPY source path
    Update CSV with error details
```

### T4.8 — Start Full Environment and Verify
```
Action:
  cd $PROJECT_ROOT
  docker compose up -d primary-kafka standby-kafka kafka-init

  Wait for init to complete:
    docker compose logs kafka-init --follow

  Expected final output:
    "Topic setup complete."

  Verify topics exist:
    docker compose exec primary-kafka \
      /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
    (should show: commit-log)

    docker compose exec standby-kafka \
      /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
    (should show: primary.commit-log)

  Start MM2:
    docker compose up -d mirrormaker2

  Check MM2 is running:
    docker compose ps
    docker compose logs mirrormaker2 | head -30
```

### T4.9 — Push Images to Docker Hub
```
Action:
  docker login
  (Docker will prompt for username and password interactively)

  docker push $DOCKERHUB_USERNAME/commit-log-producer:1.0
  docker push $DOCKERHUB_USERNAME/kafka-mm2-enhanced:1.0

  Verify on Docker Hub:
    curl -s https://hub.docker.com/v2/repositories/$DOCKERHUB_USERNAME/commit-log-producer/tags/ | grep name
    curl -s https://hub.docker.com/v2/repositories/$DOCKERHUB_USERNAME/kafka-mm2-enhanced/tags/ | grep name
```

### T4.10 — Update Task Tracker CSV
```
Action:  Mark all T4.x subtasks COMPLETE.
         Record Docker image names and tags in comments.
         Print current CSV.
```

---

## TASK-5: Automation Scripts

**Objective:** Write and validate the `run_challenge.sh` script that demonstrates all three scenarios end-to-end.

**Prerequisites:** TASK-4 approved.

**Subtasks:**

### T5.1 — Write run_challenge.sh
```
Action:  Create $PROJECT_ROOT/run_challenge.sh

Content:
  #!/bin/bash
  set -e

  GREEN="\033[32m"; RED="\033[31m"; BOLD="\033[1m"; RESET="\033[0m"
  pass() { echo -e "${GREEN}[PASS]${RESET} $1"; }
  fail() { echo -e "${RED}[FAIL]${RESET} $1"; exit 1; }

  echo -e "\n${BOLD}Starting Kafka Replication Challenge${RESET}"
  echo "Ensuring environment is up..."
  docker compose up -d primary-kafka standby-kafka kafka-init mirrormaker2
  sleep 15

  # ─────────────────────────────────────────────────────────────────────────
  # SCENARIO 1: Normal Replication
  # ─────────────────────────────────────────────────────────────────────────
  echo -e "\n${BOLD}=== SCENARIO 1: Normal Replication ===${RESET}"

  docker compose run --rm producer --count 1000
  echo "Waiting 20s for MM2 to replicate..."
  sleep 20

  STANDBY_OFFSET=$(docker compose exec standby-kafka \
    /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic primary.commit-log --time -1 2>/dev/null \
    | awk -F: '{sum += $3} END {print sum}')

  if [ "${STANDBY_OFFSET:-0}" -ge 1000 ]; then
      pass "Scenario 1: Standby received $STANDBY_OFFSET messages (expected >= 1000)"
  else
      fail "Scenario 1: Standby only has ${STANDBY_OFFSET:-0} messages — replication failed"
  fi

  # ─────────────────────────────────────────────────────────────────────────
  # SCENARIO 2: Log Truncation Detection
  # ─────────────────────────────────────────────────────────────────────────
  echo -e "\n${BOLD}=== SCENARIO 2: Log Truncation Detection ===${RESET}"

  echo "Pausing MirrorMaker2..."
  docker compose pause mirrormaker2

  echo "Producing 500 messages that will expire..."
  docker compose run --rm producer --count 500

  echo "Waiting 70s for 60s retention to expire..."
  sleep 70

  echo "Resuming MirrorMaker2..."
  docker compose unpause mirrormaker2
  sleep 15

  if docker compose logs mirrormaker2 2>/dev/null | grep -q "LOG TRUNCATION DETECTED"; then
      pass "Scenario 2: MM2 detected log truncation and logged the error"
  else
      fail "Scenario 2: MM2 did NOT detect log truncation"
  fi

  # ─────────────────────────────────────────────────────────────────────────
  # SCENARIO 3: Topic Reset Recovery
  # ─────────────────────────────────────────────────────────────────────────
  echo -e "\n${BOLD}=== SCENARIO 3: Topic Reset Recovery ===${RESET}"

  echo "Restarting MM2 to clear failed state..."
  docker compose restart mirrormaker2
  sleep 15

  echo "Pausing MM2 before topic reset..."
  docker compose pause mirrormaker2

  echo "Deleting commit-log topic..."
  docker compose exec primary-kafka \
    /opt/kafka/bin/kafka-topics.sh --delete --topic commit-log \
    --bootstrap-server localhost:9092

  sleep 3

  echo "Recreating commit-log topic..."
  docker compose exec primary-kafka \
    /opt/kafka/bin/kafka-topics.sh --create --topic commit-log \
    --partitions 1 --replication-factor 1 \
    --config log.retention.ms=60000 \
    --bootstrap-server localhost:9092

  echo "Producing 200 messages to new topic..."
  docker compose run --rm producer --count 200

  echo "Resuming MM2..."
  docker compose unpause mirrormaker2
  sleep 25

  if docker compose logs mirrormaker2 2>/dev/null | grep -q "TOPIC RESET DETECTED"; then
      pass "Scenario 3: MM2 detected topic reset"
  else
      fail "Scenario 3: MM2 did NOT detect topic reset"
  fi

  if docker compose logs mirrormaker2 2>/dev/null | grep -q "Topic reset recovery complete"; then
      pass "Scenario 3: MM2 recovered and resumed replication"
  else
      fail "Scenario 3: MM2 did NOT log recovery completion"
  fi

  echo -e "\n${BOLD}=== All Scenarios Complete ===${RESET}"
  echo "Run 'docker compose logs mirrormaker2' to review full MM2 log output."

chmod +x $PROJECT_ROOT/run_challenge.sh
```

### T5.2 — Validate Script Syntax
```
Action:
  bash -n $PROJECT_ROOT/run_challenge.sh
  If syntax errors: fix and re-validate.
  Record any issues in CSV comments.
```

### T5.3 — Execute Scenario 1 (Normal Replication)
```
Action:
  cd $PROJECT_ROOT
  
  Ensure MM2 is running fresh:
    docker compose restart mirrormaker2
    sleep 10

  Run only scenario 1 manually to verify it works before running full script:
    docker compose run --rm producer --count 1000
    sleep 20
    docker compose exec standby-kafka \
      /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
      --broker-list localhost:9092 \
      --topic primary.commit-log --time -1

  Expected: offset value >= 1000
  If not: check MM2 logs, check mm2.properties topic filter
  Update CSV with result.
```

### T5.4 — Execute Scenario 2 (Log Truncation)
```
Action:
  Manually step through scenario 2:
    docker compose pause mirrormaker2
    docker compose run --rm producer --count 500
    sleep 70
    docker compose unpause mirrormaker2
    sleep 15
    docker compose logs mirrormaker2 | grep "LOG TRUNCATION"

  Expected: log line containing "LOG TRUNCATION DETECTED"
  If not detected:
    - Verify checkForLogTruncation() was inserted correctly in T2.6
    - Verify the jar was rebuilt and the image uses the new jar
    - Check if 60s actually elapsed (retention may need log.retention.check.interval.ms adjustment)
  Update CSV.
```

### T5.5 — Execute Scenario 3 (Topic Reset)
```
Action:
  Restart MM2 fresh first:
    docker compose restart mirrormaker2
    sleep 15

  Manually step through scenario 3:
    docker compose pause mirrormaker2
    docker compose exec primary-kafka /opt/kafka/bin/kafka-topics.sh \
      --delete --topic commit-log --bootstrap-server localhost:9092
    sleep 3
    docker compose exec primary-kafka /opt/kafka/bin/kafka-topics.sh \
      --create --topic commit-log --partitions 1 --replication-factor 1 \
      --config log.retention.ms=60000 --bootstrap-server localhost:9092
    docker compose run --rm producer --count 200
    docker compose unpause mirrormaker2
    sleep 25
    docker compose logs mirrormaker2 | grep -E "TOPIC RESET|recovery complete"

  Expected: both "TOPIC RESET DETECTED" and "Topic reset recovery complete"
  Update CSV.
```

### T5.6 — Run Full run_challenge.sh End-to-End
```
Action:
  cd $PROJECT_ROOT

  Reset environment to clean state:
    docker compose down -v
    docker compose up -d primary-kafka standby-kafka kafka-init
    sleep 20
    docker compose up -d mirrormaker2
    sleep 10

  Run the full script:
    ./run_challenge.sh 2>&1 | tee run_challenge_output.log

  All three [PASS] lines must appear.
  If any [FAIL]: debug the specific scenario, fix, re-run.
  Record final output path in CSV comments.
```

### T5.7 — Update Task Tracker CSV
```
Action:  Mark all T5.x subtasks COMPLETE.
         Record run_challenge_output.log path in comments.
         Print current CSV.
```

---

## TASK-6: Documentation and Final Cleanup

**Objective:** Write the complete README.md, finalize the task tracker CSV, and produce all deliverable artifacts.

**Prerequisites:** TASK-5 approved.

**Subtasks:**

### T6.1 — Write README.md
```
Action:  Create $PROJECT_ROOT/README.md

Required sections (use exact headings):

## Kafka Data Replication Project

### Repository Links
- Kafka Fork: https://github.com/$GITHUB_USERNAME/kafka
- Pull Request: $PR_URL

### Docker Hub Images
| Image | Tag | Purpose |
|---|---|---|
| $DOCKERHUB_USERNAME/kafka-mm2-enhanced | 1.0 | Enhanced MirrorMaker 2 with fault tolerance |
| $DOCKERHUB_USERNAME/commit-log-producer | 1.0 | CLI producer for commit-log events |

### Setup Instructions
Prerequisites: Docker, Docker Compose

  git clone https://github.com/$GITHUB_USERNAME/kafka-replication-project
  cd kafka-replication-project
  export DOCKERHUB_USERNAME=<your_dockerhub_username>
  docker compose up -d

### Test Execution
  chmod +x run_challenge.sh
  ./run_challenge.sh

Expected output:
  [PASS] Scenario 1: Standby received 1000 messages
  [PASS] Scenario 2: MM2 detected log truncation
  [PASS] Scenario 3: MM2 detected topic reset
  [PASS] Scenario 3: MM2 recovered and resumed replication

### Log Analysis

Key log patterns to monitor:

  # Watch MM2 logs live
  docker compose logs -f mirrormaker2

  # Confirm truncation detection
  docker compose logs mirrormaker2 | grep "LOG TRUNCATION DETECTED"

  # Confirm topic reset detection
  docker compose logs mirrormaker2 | grep "TOPIC RESET DETECTED"

  # Confirm recovery
  docker compose logs mirrormaker2 | grep "Topic reset recovery complete"

  # Check message count on standby
  docker compose exec standby-kafka /opt/kafka/bin/kafka-run-class.sh \
    kafka.tools.GetOffsetShell --broker-list localhost:9092 \
    --topic primary.commit-log --time -1

### Design Rationale

#### Log Truncation Detection (Task 2)
MirrorMaker 2's default behavior does not detect gaps between its last
replicated offset and the broker's earliest available offset. When Kafka's
retention policy deletes messages before MM2 replicates them, vanilla MM2
silently skips those messages and continues — leaving the DR cluster with
permanent, invisible gaps in its Write-Ahead Log.

The solution adds checkForLogTruncation() called at the top of every poll()
cycle. It compares consumer.position() (MM2's next intended fetch offset)
against consumer.beginningOffsets() (the broker's earliest available offset).
If the broker's earliest offset is ahead of MM2's position, messages in between
were lost. The method throws LogTruncationException (a ConnectException subclass),
which the Connect framework surfaces as a task FAILED status — immediately visible
to operators, with no silent continuation.

Why fail-fast and not auto-recover?
Log truncation represents irrecoverable data loss. The DR cluster is now
permanently incomplete. Continuing replication would create a DR cluster
that appears healthy but cannot fully reconstruct system state on failover.
An operator must assess the gap, decide if it is acceptable, and restart with
an explicit acknowledgment.

#### Topic Reset Handling (Task 3)
Topic deletion and recreation is a planned operational action. Vanilla MM2
crashes (OffsetOutOfRangeException) or silently skips messages when the stored
checkpoint offset no longer exists in the recreated topic.

The solution uses two complementary detection mechanisms:

1. Leader Epoch Regression: Every ConsumerRecord carries the partition's leader
   epoch — a monotonically increasing counter that resets to 0 on topic recreation.
   detectTopicReset() inspects this epoch on every record. A backward jump triggers
   handleTopicReset(), which calls seekToBeginning() and clears the stale epoch
   baseline. This catches resets while MM2 is actively running.

2. OffsetOutOfRangeException Fallback: If MM2 was paused during the reset, the
   first consumer.poll() after resume throws this exception because the stored offset
   no longer exists. The catch block calls handleTopicReset() for each affected
   partition, then returns an empty list so the next poll() fetches from offset 0.

Why auto-recover and not fail-fast?
A topic reset is deliberate. The operator chose to wipe the source. The correct
response is to replicate the new topic from the beginning — keeping DR in sync
with the new source state. No data is irrecoverably lost from MM2's perspective;
the source simply started over.

### AI Usage Documentation
This project was developed with assistance from Claude (Anthropic).

Usage methodology:
- Problem decomposition: Claude analyzed the project requirements and broke
  them into sequential implementation phases with clear dependencies.
- Architecture guidance: Claude explained Kafka internals (leader epochs,
  consumer offsets, Connect framework task lifecycle) and how they relate
  to each failure scenario.
- Code generation: Claude generated initial implementations of all new
  methods. Each generated snippet was reviewed line-by-line before use.
- Debugging guidance: Claude helped interpret Kafka broker error messages
  and identify the correct API calls (beginningOffsets vs endOffsets,
  seekToBeginning vs seekToOffset).

All generated code was understood before inclusion. Key verification steps:
- Each method was compiled and tested independently before integration.
- Both failure scenarios (truncation and reset) were manually simulated
  and verified to produce the expected log output.
- The design rationale for each decision (fail-fast vs auto-recover) was
  independently reasoned through, not accepted blindly.
```

### T6.2 — Write .env.example File
```
Action:  Create $PROJECT_ROOT/.env.example

Content:
  # Copy this file to .env and fill in your values
  DOCKERHUB_USERNAME=your_dockerhub_username
  GITHUB_USERNAME=your_github_username
```

### T6.3 — Write .gitignore
```
Action:  Create $PROJECT_ROOT/.gitignore

Content:
  .env
  .env.agent
  *.log
  run_challenge_output.log
  kafka-mm2-modified.jar
```

### T6.4 — Final Task Tracker CSV Review
```
Action:
  cat $PROJECT_ROOT/task_tracker.csv

  Verify:
    - All subtasks have completion_status = COMPLETE (or SKIPPED with reason)
    - No subtasks remain PENDING or IN_PROGRESS
    - All FAILED entries have debugging_status = RESOLVED
    - All comments are filled in (no empty cells for completed tasks)

  If any issues: fix them before proceeding.
```

### T6.5 — Final Directory Structure Verification
```
Action:  Display complete project structure:
  find $PROJECT_ROOT -not -path '*/kafka_replication/*' -not -path '*/.git/*' \
    -not -path '*/target/*' -not -path '*/node_modules/*' \
    | sort | head -60

  Expected structure:
    kafka-replication-project/
    ├── .env.example
    ├── .gitignore
    ├── Dockerfile.mm2
    ├── README.md
    ├── docker-compose.yml
    ├── kafka-mm2-modified.jar
    ├── kafka-setup.sh
    ├── mm2.properties
    ├── producer/
    │   ├── Dockerfile
    │   ├── pom.xml
    │   └── src/main/java/com/replication/producer/
    │       ├── CommitLogProducer.java
    │       ├── Event.java
    │       └── EventValue.java
    ├── run_challenge.sh
    ├── run_challenge_output.log
    ├── task_tracker.csv
    └── kafka_replication/
        └── connect/mirror/src/...
```

### T6.6 — Final Deliverables Checklist
```
Action:  Display and verify each deliverable:

  [ ] Kafka fork exists:          https://github.com/$GITHUB_USERNAME/kafka
  [ ] PR opened:                  $PR_URL
  [ ] MM2 image on Docker Hub:    $DOCKERHUB_USERNAME/kafka-mm2-enhanced:1.0
  [ ] Producer image on Hub:      $DOCKERHUB_USERNAME/commit-log-producer:1.0
  [ ] docker-compose.yml:         $PROJECT_ROOT/docker-compose.yml
  [ ] run_challenge.sh:           $PROJECT_ROOT/run_challenge.sh (executable)
  [ ] README.md:                  $PROJECT_ROOT/README.md
  [ ] task_tracker.csv:           $PROJECT_ROOT/task_tracker.csv (all COMPLETE)
  [ ] All 3 scenarios passed:     run_challenge_output.log shows [PASS] x4

  Mark any unchecked items and resolve before final approval.
```

### T6.7 — Print Final Task Tracker CSV
```
Action:  cat $PROJECT_ROOT/task_tracker.csv
         This is the final state of all work done.
         Confirm it is complete and accurate.
```

---

## ERROR HANDLING PROTOCOL

### When a Subtask Fails

1. Immediately update CSV: `completion_status = FAILED`, `debugging_status = IN_PROGRESS`
2. Display the full error output — do not truncate
3. Diagnose: identify the root cause (missing dependency, wrong API, syntax error, etc.)
4. Attempt fix (maximum 3 automated retry attempts per subtask)
5. After each fix attempt, re-run the subtask
6. If fixed: update `completion_status = COMPLETE`, `debugging_status = RESOLVED`, add fix note to comments
7. If unfixed after 3 attempts: update `debugging_status = UNRESOLVED`, display a clear message to the user explaining what failed and what manual action is needed, then PAUSE and wait for user input

### Common Failures and Fixes

| Failure | Likely Cause | Fix |
|---|---|---|
| Docker permission denied | User not in docker group | `newgrp docker` or re-login |
| Gradle build fails: cannot find symbol | Wrong import or method name in MirrorSourceTask | Read actual MM2 source, verify API |
| MM2 does not detect truncation | Jar not rebuilt after code change, or image uses old jar | Rebuild jar, rebuild image |
| Standby offset not increasing | MM2 topic filter wrong, or wrong consumer group | Check mm2.properties topics= line |
| OffsetOutOfRangeException not caught | Wrong consumer variable name used in catch block | Read actual poll() method in source |
| Docker Compose pulling wrong image | DOCKERHUB_USERNAME not exported | `export DOCKERHUB_USERNAME=...` |

---

## INITIAL CSV CONTENT

When creating the CSV in T0.9, pre-populate ALL rows as follows:

```csv
main_task,subtask_id,subtask_description,completion_status,debugging_status,comments_bugs
TASK-0,T0.1,Detect operating system and set OS_TYPE variable,PENDING,NONE,
TASK-0,T0.2,Check if Docker is already installed,PENDING,NONE,
TASK-0,T0.3,Install Docker Engine,PENDING,NONE,
TASK-0,T0.4,Verify Docker works with hello-world,PENDING,NONE,
TASK-0,T0.5,Install Java 17,PENDING,NONE,
TASK-0,T0.6,Install Maven,PENDING,NONE,
TASK-0,T0.7,Install Git,PENDING,NONE,
TASK-0,T0.8,Create project workspace directory,PENDING,NONE,
TASK-0,T0.9,Initialize task tracker CSV with all subtasks,PENDING,NONE,
TASK-0,T0.10,Prompt for GitHub and Docker Hub usernames,PENDING,NONE,
TASK-1,T1.1,Create producer Maven directory structure,PENDING,NONE,
TASK-1,T1.2,Write producer pom.xml with dependencies,PENDING,NONE,
TASK-1,T1.3,Write EventValue.java data model,PENDING,NONE,
TASK-1,T1.4,Write Event.java data model,PENDING,NONE,
TASK-1,T1.5,Write CommitLogProducer.java main class,PENDING,NONE,
TASK-1,T1.6,Write logback.xml logging config,PENDING,NONE,
TASK-1,T1.7,Write producer Dockerfile (multi-stage),PENDING,NONE,
TASK-1,T1.8,Compile and verify producer JAR locally,PENDING,NONE,
TASK-1,T1.9,Update task tracker CSV for TASK-1,PENDING,NONE,
TASK-2,T2.1,Fork and clone Kafka repository at v4.0.0,PENDING,NONE,
TASK-2,T2.2,Locate MirrorSourceTask.java in MM2 source,PENDING,NONE,
TASK-2,T2.3,Read and analyze poll() method insertion points,PENDING,NONE,
TASK-2,T2.4,Create LogTruncationException.java,PENDING,NONE,
TASK-2,T2.5,Add required imports to MirrorSourceTask.java,PENDING,NONE,
TASK-2,T2.6,Add checkForLogTruncation() private method,PENDING,NONE,
TASK-2,T2.7,Wire checkForLogTruncation() into poll(),PENDING,NONE,
TASK-2,T2.8,Build MM2 jar and verify compilation,PENDING,NONE,
TASK-2,T2.9,Update task tracker CSV for TASK-2,PENDING,NONE,
TASK-3,T3.1,Add lastSeenLeaderEpoch field to MirrorSourceTask,PENDING,NONE,
TASK-3,T3.2,Add detectTopicReset() private method,PENDING,NONE,
TASK-3,T3.3,Add handleTopicReset() private method,PENDING,NONE,
TASK-3,T3.4,Wrap consumer.poll() with OffsetOutOfRangeException catch,PENDING,NONE,
TASK-3,T3.5,Add detectTopicReset() call after consumer.poll(),PENDING,NONE,
TASK-3,T3.6,Full rebuild of MM2 jar,PENDING,NONE,
TASK-3,T3.7,Git commit MM2 changes and push branch,PENDING,NONE,
TASK-3,T3.8,Instruct user to open Pull Request,PENDING,NONE,
TASK-3,T3.9,Update task tracker CSV for TASK-3,PENDING,NONE,
TASK-4,T4.1,Write mm2.properties configuration file,PENDING,NONE,
TASK-4,T4.2,Write MM2 Dockerfile,PENDING,NONE,
TASK-4,T4.3,Verify MM2 jar filename in base Docker image,PENDING,NONE,
TASK-4,T4.4,Write kafka-setup.sh topic init script,PENDING,NONE,
TASK-4,T4.5,Write docker-compose.yml with all 4 services,PENDING,NONE,
TASK-4,T4.6,Build producer Docker image,PENDING,NONE,
TASK-4,T4.7,Build MM2 Docker image,PENDING,NONE,
TASK-4,T4.8,Start full environment and verify topics,PENDING,NONE,
TASK-4,T4.9,Push both images to Docker Hub,PENDING,NONE,
TASK-4,T4.10,Update task tracker CSV for TASK-4,PENDING,NONE,
TASK-5,T5.1,Write run_challenge.sh automation script,PENDING,NONE,
TASK-5,T5.2,Validate script syntax with bash -n,PENDING,NONE,
TASK-5,T5.3,Execute Scenario 1 (normal replication) manually,PENDING,NONE,
TASK-5,T5.4,Execute Scenario 2 (log truncation) manually,PENDING,NONE,
TASK-5,T5.5,Execute Scenario 3 (topic reset) manually,PENDING,NONE,
TASK-5,T5.6,Run full run_challenge.sh end-to-end,PENDING,NONE,
TASK-5,T5.7,Update task tracker CSV for TASK-5,PENDING,NONE,
TASK-6,T6.1,Write complete README.md,PENDING,NONE,
TASK-6,T6.2,Write .env.example file,PENDING,NONE,
TASK-6,T6.3,Write .gitignore file,PENDING,NONE,
TASK-6,T6.4,Final task tracker CSV review and completion check,PENDING,NONE,
TASK-6,T6.5,Final directory structure verification,PENDING,NONE,
TASK-6,T6.6,Final deliverables checklist verification,PENDING,NONE,
TASK-6,T6.7,Print final task tracker CSV,PENDING,NONE,
```

---

## AGENT STARTUP SEQUENCE

When this agent.md file is loaded, execute the following sequence immediately:

1. Print: "Loading Kafka Data Replication Agent. Reading instructions..."
2. Confirm you have read and understood all sections of this document
3. Print the complete list of main tasks and their subtask counts
4. Print: "Beginning with TASK-0: Prerequisites and Environment Setup"
5. Begin T0.1 immediately — do not wait for further input
6. Follow the sequential execution rules from that point forward

**You are now ready. Begin TASK-0.**