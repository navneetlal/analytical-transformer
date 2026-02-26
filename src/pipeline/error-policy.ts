import type { PipelineRecord, ProcessResult } from '../types/message.js';
import type { Transformer } from './transformer.js';
import { logger } from '../kafka/logger.js';

/**
 * Runs a single record through the ordered transformer chain with bounded
 * retries and exponential backoff.  Returns a typed result so callers never
 * need to catch – routing to output vs DLQ is handled upstream.
 */
export async function processWithRetries(
  record: PipelineRecord,
  transformers: Transformer[],
  maxRetries: number,
  backoffMs: number,
): Promise<ProcessResult> {
  let lastError: Error = new Error('unknown error');
  let attempts = 0;

  while (attempts <= maxRetries) {
    try {
      let current = record;
      for (const transform of transformers) {
        current = await transform(current);
      }

      return {
        ok: true,
        record: current,
        outbound: {
          key: current.key,
          value: JSON.stringify(current.payload),
        },
      };
    } catch (err) {
      lastError = err instanceof Error ? err : new Error(String(err));
      attempts++;

      if (attempts <= maxRetries) {
        const delay = backoffMs * Math.pow(2, attempts - 1);
        logger.warn(
          { topic: record.topic, partition: record.partition, offset: record.offset, attempt: attempts, delay },
          'processing failed, retrying',
        );
        await sleep(delay);
      }
    }
  }

  logger.error(
    { topic: record.topic, partition: record.partition, offset: record.offset, attempts, error: lastError.message },
    'processing exhausted retries – routing to DLQ',
  );

  return { ok: false, record, error: lastError, attempts };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
