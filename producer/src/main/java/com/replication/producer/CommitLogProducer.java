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
