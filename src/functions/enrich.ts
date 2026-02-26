import type { PipelineRecord } from '../types/message.js';

/**
 * Enriches the payload with server-side metadata before it is forwarded to the
 * output topic.  Add any external lookups or joins here.
 */
export default async function enrich(record: PipelineRecord): Promise<PipelineRecord> {
  const payload = record.payload as Record<string, unknown>;

  return {
    ...record,
    payload: {
      ...payload,
      _enrichedAt: new Date().toISOString(),
      _source: record.topic,
    },
  };
}
