import type { PipelineRecord, ProcessResult } from '../types/message.js';
import type { Transformer } from './transformer.js';
import { processWithRetries } from './error-policy.js';
import type { Env } from '../config/env.js';

/**
 * Processes a single record through the transformer chain with retry/backoff.
 * Delegates retry semantics entirely to processWithRetries so this module
 * stays focused on calling the correct pipeline steps.
 */
export async function processMessage(
  record: PipelineRecord,
  transformers: Transformer[],
  env: Pick<Env, 'PROCESS_MAX_RETRIES' | 'PROCESS_RETRY_BACKOFF_MS'>,
): Promise<ProcessResult> {
  return processWithRetries(record, transformers, env.PROCESS_MAX_RETRIES, env.PROCESS_RETRY_BACKOFF_MS);
}
