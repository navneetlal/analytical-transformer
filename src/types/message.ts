import type { KafkaMessage } from 'kafkajs';

/** A Kafka record enriched with routing metadata for use inside the pipeline. */
export interface PipelineRecord {
  topic: string;
  partition: number;
  /** String offset as returned by kafkajs. */
  offset: string;
  key: string | null;
  /** Parsed JSON payload. Parsing happens once at ingestion. */
  payload: unknown;
  /** Original raw kafkajs message for any low-level access needed. */
  raw: KafkaMessage;
}

/** The shape every output/DLQ message sent to Kafka must conform to. */
export interface OutboundMessage {
  key: string | null;
  value: string;
  headers?: Record<string, string>;
}

/** Successful result of running a record through the pipeline. */
export interface ProcessSuccess {
  ok: true;
  record: PipelineRecord;
  outbound: OutboundMessage;
}

/** Failed result after exhausting retries. */
export interface ProcessFailure {
  ok: false;
  record: PipelineRecord;
  error: Error;
  attempts: number;
}

export type ProcessResult = ProcessSuccess | ProcessFailure;

/** Offset to commit for a specific topic/partition. */
export interface ResolvedOffset {
  topic: string;
  partition: number;
  /** The next offset to commit (record.offset + 1). */
  offset: string;
}

/** Parsed output of processing an entire batch. */
export interface BatchResult {
  outputMessages: OutboundMessage[];
  dlqMessages: OutboundMessage[];
  offsetsToCommit: ResolvedOffset[];
}
