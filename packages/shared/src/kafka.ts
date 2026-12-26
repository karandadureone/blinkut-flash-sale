import {
  Kafka,
  logLevel,
  type Admin,
  type Consumer,
  type EachMessagePayload,
  type Producer,
} from 'kafkajs';
import type { Logger } from 'pino';
import { runWithCorrelation } from './correlation';
import { sleep } from './env';
import {
  TOPICS,
  TOPIC_CONFIGS,
  dlqTopicFor,
  parseEvent,
  type DlqRecord,
  type EventEnvelope,
} from './events';
import { domain } from './metrics';

export function createKafka(clientId: string, brokers = process.env.KAFKA_BROKERS || 'localhost:59092'): Kafka {
  return new Kafka({
    clientId,
    brokers: brokers.split(',').map((b) => b.trim()),
    logLevel: logLevel.WARN,
    connectionTimeout: 3000,
    requestTimeout: 15000,
    retry: { retries: 5, initialRetryTime: 200, maxRetryTime: 2000 },
  });
}

export async function createProducer(kafka: Kafka): Promise<Producer> {
  const producer = kafka.producer({
    idempotent: true,
    maxInFlightRequests: 1,
    allowAutoTopicCreation: false,
  });
  await producer.connect();
  return producer;
}

export async function ensureTopics(admin: Admin): Promise<void> {
  await admin.connect();
  try {
    await admin.createTopics({
      waitForLeaders: true,
      timeout: 20_000,
      topics: TOPIC_CONFIGS.map((t) => ({
        topic: t.topic,
        numPartitions: t.numPartitions,
        replicationFactor: t.replicationFactor,
        configEntries: t.configEntries,
      })),
    });
  } finally {
    await admin.disconnect();
  }
}

export type ConsumerHandlerResult = 'processed' | 'duplicate' | void;
export type ConsumerHandler = (event: EventEnvelope) => Promise<ConsumerHandlerResult>;

export interface RunConsumerOptions {
  kafka: Kafka;
  groupId: string;
  topic: string;
  service: string;
  logger: Logger;
  producer: Producer;
  handler: ConsumerHandler;
  dlqTopic?: string;
  maxAttempts?: number;
  retryBackoffMs?: number;
  fromBeginning?: boolean;
  onReady?: () => void;
}

export async function runConsumer(opts: RunConsumerOptions): Promise<Consumer> {
  const {
    kafka,
    groupId,
    topic,
    service,
    logger,
    producer,
    handler,
    dlqTopic = dlqTopicFor(topic),
    maxAttempts = 3,
    retryBackoffMs = 150,
    fromBeginning = true,
  } = opts;
  const consumer = kafka.consumer({
    groupId,
    sessionTimeout: 15_000,
    heartbeatInterval: 3_000,
    allowAutoTopicCreation: false,
  });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning });

  const sendToDlq = async (
    payload: EachMessagePayload,
    originalEvent: unknown,
    error: unknown,
    attempts: number,
  ): Promise<void> => {
    const record: DlqRecord = {
      original_topic: payload.topic,
      original_key: payload.message.key ? payload.message.key.toString() : null,
      original_event: originalEvent,
      consumer: groupId,
      error: error instanceof Error ? error.message : String(error),
      attempts,
      failed_at: new Date().toISOString(),
    };
    await producer.send({
      topic: dlqTopic,
      acks: -1,
      messages: [
        {
          key: payload.message.key ?? null,
          value: JSON.stringify(record),
          headers: { 'x-original-topic': topic, 'x-consumer': groupId },
        },
      ],
    });
    domain.dlqEvents.inc({ service, topic: dlqTopic });
    domain.eventsProcessed.inc({ service, topic, result: 'failed' });
    logger.error(
      {
        topic,
        partition: payload.partition,
        offset: payload.message.offset,
        dlq_topic: dlqTopic,
        consumer_group: groupId,
        error: record.error,
        attempts,
      },
      'event routed to DLQ',
    );
  };

  await consumer.run({
    autoCommit: true,
    eachMessage: async (payload) => {
      const raw = payload.message.value;
      if (!raw) return;
      let event: EventEnvelope;
      try {
        event = parseEvent(raw);
      } catch (err) {
        await runWithCorrelation(undefined, () =>
          sendToDlq(payload, { raw: raw.toString('utf8').slice(0, 4096) }, err, 1),
        );
        return;
      }

      let lastError: unknown;
      for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        try {
          const result = await runWithCorrelation(event.correlation_id, () => handler(event));
          domain.eventsProcessed.inc({ service, topic, result: result ?? 'processed' });
          return;
        } catch (err) {
          lastError = err;
          logger.warn(
            {
              err,
              event_id: event.id,
              event_type: event.type,
              topic,
              partition: payload.partition,
              offset: payload.message.offset,
              attempt,
              max_attempts: maxAttempts,
            },
            'consumer handler failed',
          );
          if (attempt < maxAttempts) await sleep(retryBackoffMs * attempt);
        }
      }
      await runWithCorrelation(event.correlation_id, () => sendToDlq(payload, event, lastError, maxAttempts));
    },
  });
  opts.onReady?.();
  return consumer;
}

export { TOPICS };
