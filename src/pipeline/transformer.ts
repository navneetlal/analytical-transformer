import type { PipelineRecord } from '../types/message.js';

/**
 * The contract every pluggable function module must satisfy.
 *
 * A transformer receives the current record, can mutate or replace the payload,
 * and must return the (possibly modified) record.  Throw to signal a processing
 * failure – the caller handles retries and DLQ routing.
 */
export type Transformer = (record: PipelineRecord) => Promise<PipelineRecord> | PipelineRecord;

/**
 * The shape every file inside src/functions/ must export as its default export.
 */
export interface TransformerModule {
  default: Transformer;
}
