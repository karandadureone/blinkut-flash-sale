import { TOPIC_CONFIGS, createKafka, ensureTopics } from '@blinkut/shared';
import { cfg } from './lib';

async function main(): Promise<void> {
  const kafka = createKafka('blinkut-init-topics', cfg.kafkaBrokers);
  await ensureTopics(kafka.admin());
  console.log(`Topics ready on ${cfg.kafkaBrokers}:`);
  for (const t of TOPIC_CONFIGS) {
    console.log(`  - ${t.topic} (partitions=${t.numPartitions}, retention=${t.configEntries.find((c) => c.name === 'retention.ms')?.value ?? 'default'}ms)`);
  }
}

main().catch((err) => {
  console.error(`init-topics failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
