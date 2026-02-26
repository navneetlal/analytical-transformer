import type { PipelineRecord, OutboundMessage } from '../types/message.js';

export interface DlqPayload {
  error: string;
  stack: string | undefined;
  attempts: number;
  sourceTopic: string;
  partition: number;
  offset: string;
  timestamp: string;
  originalKey: string | null;
  originalPayload: unknown;
}

/**
 * Wraps a failed record and its error into a structured DLQ message.
 * The DLQ consumer can use these fields to alert, replay, or discard messages.
 */
export function toDlqMessage(
  record: PipelineRecord,
  error: Error,
  attempts: number,
): OutboundMessage {
  const payload: DlqPayload = {
    error: error.message,
    stack: error.stack,
    attempts,
    sourceTopic: record.topic,
    partition: record.partition,
    offset: record.offset,
    timestamp: new Date().toISOString(),
    originalKey: record.key,
    originalPayload: record.payload,
  };

  return {
    key: record.key,
    value: JSON.stringify(payload),
    headers: {
      'x-dlq-source-topic': record.topic,
      'x-dlq-partition': String(record.partition),
      'x-dlq-offset': record.offset,
      'x-dlq-error': error.message.slice(0, 256),
    },
  };
}
