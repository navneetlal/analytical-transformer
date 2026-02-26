import type { PipelineRecord } from '../types/message.js';

/**
 * Validates that the payload is a non-null object with a required `eventType`
 * field.  Throw to reject the message and route it to DLQ after retries.
 */
export default async function validate(record: PipelineRecord): Promise<PipelineRecord> {
  const payload = record.payload as Record<string, unknown>;

  if (typeof payload !== 'object' || payload === null) {
    throw new Error(`validate: payload must be an object, got ${typeof payload}`);
  }

  if (!payload['eventType'] || typeof payload['eventType'] !== 'string') {
    throw new Error('validate: missing or invalid field "eventType"');
  }

  return record;
}
