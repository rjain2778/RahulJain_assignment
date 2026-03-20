#!/bin/bash
set -e

# ---------------------------------------------------------------------------
# wait_for_kafka <bootstrap-server> <friendly-name>
#
# Loops until kafka-topics.sh --list succeeds, meaning the broker is fully
# up and accepting client connections. Much more reliable than a fixed sleep.
# ---------------------------------------------------------------------------
wait_for_kafka() {
  local server=$1
  local name=$2
  echo "Waiting for $name at $server to be ready..."
  until /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server "$server" > /dev/null 2>&1; do
    echo "  $name not ready yet, retrying in 3s..."
    sleep 3
  done
  echo "$name is ready."
}

# Wait for both brokers to be fully accepting connections
wait_for_kafka "primary-kafka:9092" "primary-kafka"
wait_for_kafka "standby-kafka:9095" "standby-kafka"

# ---------------------------------------------------------------------------
# Create commit-log on primary
# --config retention.ms=60000 sets 60-second retention at the TOPIC level.
# This overrides any broker-level retention and is what the truncation test
# depends on. Without this the test will not trigger truncation in time.
# --if-not-exists prevents errors if the script is re-run.
# ---------------------------------------------------------------------------
echo "Creating commit-log topic on primary (retention=60s)..."
/opt/kafka/bin/kafka-topics.sh --create \
  --topic commit-log \
  --partitions 1 \
  --replication-factor 1 \
  --config retention.ms=60000 \
  --if-not-exists \
  --bootstrap-server primary-kafka:9092

echo "Verifying commit-log topic config..."
/opt/kafka/bin/kafka-topics.sh --describe \
  --topic commit-log \
  --bootstrap-server primary-kafka:9092

# ---------------------------------------------------------------------------
# Create primary.commit-log on standby
# MM2 can auto-create this but explicit creation is more reliable and lets
# us control partition count and replication factor precisely.
# ---------------------------------------------------------------------------
echo "Creating primary.commit-log topic on standby..."
/opt/kafka/bin/kafka-topics.sh --create \
  --topic primary.commit-log \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists \
  --bootstrap-server standby-kafka:9095

echo "Verifying primary.commit-log topic..."
/opt/kafka/bin/kafka-topics.sh --describe \
  --topic primary.commit-log \
  --bootstrap-server standby-kafka:9095

echo ""
echo "Topic initialisation complete."
echo "  primary:  commit-log         (retention.ms=60000)"
echo "  standby:  primary.commit-log"
