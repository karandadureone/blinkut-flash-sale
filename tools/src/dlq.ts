import { TOPICS, createKafka, type DlqRecord, type EventEnvelope } from '@blinkut/shared';
import { cfg, parseArgs } from './lib';

interface DlqMessage {
  index: number;
  dlq_topic: string;
  partition: number;
  offset: string;
  key: string | null;
  record: DlqRecord | null;
  raw: string;
}

async function readTopic(kafka: ReturnType<typeof createKafka>, topic: string, idleMs: number, maxWaitMs: number): Promise<DlqMessage[]> {
  const consumer = kafka.consumer({ groupId: `dlq-tool-${Date.now()}-${Math.floor(Math.random() * 1e6)}`, sessionTimeout: 10_000 });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  const messages: DlqMessage[] = [];
  let lastMessageAt = Date.now();
  let stopping = false;
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic: t, partition, message }) => {
      if (stopping) return;
      lastMessageAt = Date.now();
      const raw = message.value ? message.value.toString('utf8') : '';
      let record: DlqRecord | null = null;
      try {
        record = JSON.parse(raw) as DlqRecord;
      } catch {
        record = null;
      }
      messages.push({
        index: messages.length,
        dlq_topic: t,
        partition,
        offset: message.offset,
        key: message.key ? message.key.toString('utf8') : null,
        record,
        raw,
      });
    },
  });
  const startedAt = Date.now();
  while (Date.now() - startedAt < maxWaitMs) {
    await new Promise((r) => setTimeout(r, 100));
    const idleFor = Date.now() - lastMessageAt;
    if (messages.length > 0 && idleFor >= idleMs) break;
    if (messages.length === 0 && Date.now() - startedAt >= Math.max(idleMs, 3000)) break;
  }
  stopping = true;
  await consumer.disconnect().catch(() => undefined);
  return messages;
}

async function main(): Promise<void> {
  const args = parseArgs();
  const topicFilter = typeof args.topic === 'string' ? args.topic : null;
  const topics = [TOPICS.INVENTORY_DLQ, TOPICS.ORDERS_DLQ].filter((t) => !topicFilter || t === topicFilter || topicFilter === 'all');
  const idleMs = typeof args.wait === 'string' ? Number(args.wait) : 1800;
  const kafka = createKafka('blinkut-dlq-tool', cfg.kafkaBrokers);

  const all: DlqMessage[] = [];
  for (const topic of topics) {
    const msgs = await readTopic(kafka, topic, idleMs, 8000);
    for (const m of msgs) {
      m.index = all.length;
      all.push(m);
    }
  }

  if (args.json) {
    console.log(JSON.stringify({ topics, count: all.length, messages: all.map((m) => ({ index: m.index, dlq_topic: m.dlq_topic, partition: m.partition, offset: m.offset, key: m.key, record: m.record })) }, null, 2));
  } else {
    console.log(`DLQ scan (${topics.join(', ')}): ${all.length} message(s)`);
    for (const m of all) {
      const r = m.record;
      const orig = r?.original_event as Partial<EventEnvelope> | undefined;
      console.log(
        `  [${m.index}] ${m.dlq_topic} partition=${m.partition} offset=${m.offset} consumer=${r?.consumer ?? '?'} attempts=${r?.attempts ?? '?'} original_topic=${r?.original_topic ?? '?'} original_event=${orig?.id ?? '?'} (${orig?.type ?? '?'}) error=${r?.error ?? 'unparseable'}`,
      );
    }
  }

  if (args.replay === undefined || args.replay === false) return;

  const selection = String(args.replay);
  const indexes = new Set<number>();
  if (selection === 'all' || selection === 'true') {
    for (const m of all) indexes.add(m.index);
  } else {
    for (const part of selection.split(',')) {
      const n = Number.parseInt(part.trim(), 10);
      if (Number.isInteger(n) && n >= 0 && n < all.length) indexes.add(n);
      else throw new Error(`Invalid DLQ index ${JSON.stringify(part)} (have ${all.length} messages)`);
    }
  }
  if (indexes.size === 0) {
    console.log('Nothing to replay.');
    return;
  }

  const producer = kafka.producer({ idempotent: true, allowAutoTopicCreation: false });
  await producer.connect();
  let replayed = 0;
  for (const m of all) {
    if (!indexes.has(m.index)) continue;
    if (!m.record || !m.record.original_topic || !m.record.original_event) {
      console.error(`  skip [${m.index}]: unparseable DLQ record`);
      continue;
    }
    const envelope = m.record.original_event as EventEnvelope;
    await producer.send({
      topic: m.record.original_topic,
      acks: -1,
      messages: [
        {
          key: m.record.original_key ?? m.key,
          value: JSON.stringify(envelope),
          headers: {
            'x-replayed-from-dlq': m.dlq_topic,
            'x-event-id': String(envelope.id ?? ''),
            'x-event-type': String(envelope.type ?? ''),
            'x-correlation-id': String(envelope.correlation_id ?? ''),
          },
        },
      ],
    });
    replayed++;
    console.log(`  replayed [${m.index}] -> ${m.record.original_topic} key=${m.record.original_key ?? m.key ?? 'null'} event=${envelope.id} (${envelope.type})`);
  }
  await producer.disconnect();
  console.log(`Replayed ${replayed} DLQ message(s). Original DLQ records are retained for audit.`);
}

main().catch((err) => {
  console.error(`dlq failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
