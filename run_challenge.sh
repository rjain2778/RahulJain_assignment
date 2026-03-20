#!/bin/bash
set -e

GREEN="\033[32m"; RED="\033[31m"; BOLD="\033[1m"; RESET="\033[0m"
pass() { echo -e "${GREEN}[PASS]${RESET} $1"; }
fail() { echo -e "${RED}[FAIL]${RESET} $1"; exit 1; }

echo -e "\n${BOLD}Starting Kafka Replication Challenge${RESET}"
echo "Ensuring environment is up..."
docker compose up -d primary-kafka standby-kafka kafka-init mirrormaker2
sleep 15

# SCENARIO 1: Normal Replication
echo -e "\n${BOLD}=== SCENARIO 1: Normal Replication ===${RESET}"

docker compose run --rm producer --count 1000
echo "Waiting 20s for MM2 to replicate..."
sleep 20

STANDBY_OFFSET=$(docker compose exec standby-kafka \
  /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9093 \
  --topic primary.commit-log --time -1 2>/dev/null \
  | awk -F: '{sum += $3} END {print sum}')

if [ "${STANDBY_OFFSET:-0}" -ge 1000 ]; then
    pass "Scenario 1: Standby received $STANDBY_OFFSET messages (expected >= 1000)"
else
    fail "Scenario 1: Standby only has ${STANDBY_OFFSET:-0} messages -- replication failed"
fi

# SCENARIO 2: Log Truncation Detection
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

# SCENARIO 3: Topic Reset Recovery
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
