import type { Consumer, Producer } from 'kafkajs';
import type { PipelineRecord, BatchResult, ResolvedOffset } from '../types/message.js';
import type { Transformer } from './transformer.js';
import type { Env } from '../config/env.js';
import { processMessage } from './process-message.js';
import { toDlqMessage } from './to-dlq-message.js';

/**
 * Processes every record in a batch concurrently, then splits results into
 * output messages (success) and DLQ messages (exhausted retries).
 *
 * Offsets are gathered for all records regardless of success/failure so the
 * caller can commit them once both output and DLQ sends succeed.
 */
export async function processBatch(
  batch: PipelineRecord[],
  transformers: Transformer[],
  env: Pick<Env, 'PROCESS_MAX_RETRIES' | 'PROCESS_RETRY_BACKOFF_MS'>,
): Promise<BatchResult> {
  // Process all records in the batch concurrently
  const results = await Promise.all(
    batch.map((record) => processMessage(record, transformers, env)),
  );

  const outputMessages: BatchResult['outputMessages'] = [];
  const dlqMessages: BatchResult['dlqMessages'] = [];
  const offsetsToCommit: ResolvedOffset[] = [];

  for (const result of results) {
    if (result.ok) {
      outputMessages.push(result.outbound);
    } else {
      dlqMessages.push(toDlqMessage(result.record, result.error, result.attempts));
    }
    // Commit offset = record offset + 1
    offsetsToCommit.push({
      topic: result.record.topic,
      partition: result.record.partition,
      offset: String(Number(result.record.offset) + 1),
    });
  }

  return { outputMessages, dlqMessages, offsetsToCommit };
}

/**
 * Commits resolved offsets back to Kafka.  Groups by topic+partition and
 * commits only the highest resolved offset per partition to minimise broker
 * round-trips.
 */
export async function commitResolvedOffsets(
  consumer: Consumer,
  offsets: ResolvedOffset[],
): Promise<void> {
  // Deduplicate: keep the highest offset per topic/partition
  const highWater = new Map<string, ResolvedOffset>();
  for (const o of offsets) {
    const key = `${o.topic}:${o.partition}`;
    const existing = highWater.get(key);
    if (!existing || Number(o.offset) > Number(existing.offset)) {
      highWater.set(key, o);
    }
  }

  await consumer.commitOffsets(
    Array.from(highWater.values()).map(({ topic, partition, offset }) => ({
      topic,
      partition,
      offset,
    })),
  );
}

/**
 * Sends output and DLQ messages to their respective Kafka topics.
 * Throws if either send fails so the caller can decide not to commit offsets.
 */
export async function publishBatchResults(
  producer: Producer,
  outputTopic: string,
  dlqTopic: string,
  result: BatchResult,
): Promise<void> {
  if (result.outputMessages.length > 0) {
    await producer.send({
      topic: outputTopic,
      messages: result.outputMessages.map((m) => ({
        key: m.key,
        value: m.value,
        headers: m.headers,
      })),
      compression: 1, // GZIP – balances CPU cost vs network for analytical payloads
    });
  }

  if (result.dlqMessages.length > 0) {
    await producer.send({
      topic: dlqTopic,
      messages: result.dlqMessages.map((m) => ({
        key: m.key,
        value: m.value,
        headers: m.headers,
      })),
    });
  }
}
