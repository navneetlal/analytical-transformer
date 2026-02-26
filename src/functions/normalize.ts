import type { PipelineRecord } from '../types/message.js';

/**
 * Normalizes field names to camelCase and removes internal underscore-prefixed
 * metadata fields added by upstream steps.  Extend with any schema
 * normalization rules required by the downstream consumer.
 */
export default async function normalize(record: PipelineRecord): Promise<PipelineRecord> {
  const payload = record.payload as Record<string, unknown>;

  const normalized: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(payload)) {
    // Keep internal metadata fields untouched
    if (key.startsWith('_')) {
      normalized[key] = value;
      continue;
    }
    const camelKey = key.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());
    normalized[camelKey] = value;
  }

  return { ...record, payload: normalized };
}
