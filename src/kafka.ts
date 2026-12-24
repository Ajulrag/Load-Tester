import { Kafka, logLevel, type Producer } from 'kafkajs';
import { config } from './config.js';
import type { SubmissionEvent } from './types.js';

const kafka = new Kafka({
  clientId: config.KAFKA_CLIENT_ID,
  brokers: config.KAFKA_BROKERS,
  logLevel: logLevel.WARN,
  retry: {
    initialRetryTime: 100,
    // Keep default high/unbounded retries when idempotent: true so KafkaJS
    // preserves broker-side exactly-once delivery guarantees on retries.
    retries: Number.MAX_SAFE_INTEGER,
  },
});

const producer: Producer = kafka.producer({
  // Idempotent producer guarantees broker-side deduplication on transient
  // network retries inside KafkaJS (requires maxInFlightRequests <= 5).
  idempotent: true,
  maxInFlightRequests: 5,
  allowAutoTopicCreation: true,
});

let connected = false;

export async function connectKafkaProducer(): Promise<void> {
  if (connected) return;
  await producer.connect();
  connected = true;
}

export async function disconnectKafkaProducer(): Promise<void> {
  if (!connected) return;
  await producer.disconnect();
  connected = false;
}

/**
 * Publishes a single newly-stored submission event to Redpanda/Kafka.
 *
 * Partitioning tradeoff:
 * - We key messages by `idempotency_key` (high cardinality) so writes spread
 *   evenly across all 3 partitions during a 100k burst.
 * - Because our Flink aggregation is commutative (COUNT per form per hour),
 *   strict per-form ordering across partitions is unnecessary, avoiding hot
 *   partition skew if one form dominates traffic.
 */
export async function publishSubmissionEvent(event: SubmissionEvent): Promise<void> {
  await producer.send({
    topic: config.KAFKA_TOPIC,
    acks: -1, // Wait for leader + ISR ack for durability with idempotent producer
    messages: [
      {
        key: event.idempotency_key,
        value: JSON.stringify(event),
      },
    ],
  });
}
