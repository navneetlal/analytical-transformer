import { bufferTime, filter, mergeMap, Subject, takeUntil } from 'rxjs';
import { env } from './config/env.js';
import { createConsumer, createProducer } from './kafka/client.js';
import { logger } from './kafka/logger.js';
import { createConsumerStream } from './pipeline/consumer-stream.js';
import { loadTransformers } from './pipeline/load-functions.js';
import { processBatch, publishBatchResults, commitResolvedOffsets } from './pipeline/process-batch.js';

async function main(): Promise<void> {
  logger.info('Starting analytics-transformer');

  // ── Startup validation: load and validate all pipeline steps ──────────────
  logger.info({ steps: env.PIPELINE_STEPS }, 'Loading pipeline functions');
  const transformers = await loadTransformers(env.PIPELINE_STEPS);
  logger.info({ count: transformers.length }, 'Pipeline functions loaded');

  // ── Kafka setup ───────────────────────────────────────────────────────────
  const producer = await createProducer(env);
  const consumer = await createConsumer(env);

  // ── Graceful shutdown signal ───────────────────────────────────────────────
  const shutdown$ = new Subject<void>();

  async function gracefulShutdown(signal: string): Promise<void> {
    logger.info({ signal }, 'Shutdown signal received, draining pipeline…');
    shutdown$.next();
    shutdown$.complete();

    // Give in-flight mergeMap calls a moment to finish before disconnecting
    await new Promise((resolve) => setTimeout(resolve, env.BATCH_MAX_WAIT_MS + 500));

    await consumer.disconnect();
    await producer.disconnect();
    logger.info('Kafka connections closed, exiting');
    process.exit(0);
  }

  process.on('SIGTERM', () => void gracefulShutdown('SIGTERM'));
  process.on('SIGINT', () => void gracefulShutdown('SIGINT'));

  // ── RxJS pipeline ─────────────────────────────────────────────────────────
  const source$ = createConsumerStream(consumer, env.KAFKA_INPUT_TOPIC, env.KAFKA_FROM_BEGINNING);

  source$
    .pipe(
      takeUntil(shutdown$),

      // Count-or-time batch: flush when BATCH_SIZE is reached or BATCH_MAX_WAIT_MS elapses.
      // filter removes the empty arrays emitted during idle intervals so we
      // never send empty producer.send() calls.
      bufferTime(env.BATCH_MAX_WAIT_MS, undefined, env.BATCH_SIZE),
      filter((batch) => batch.length > 0),

      // RX_CONCURRENCY batches may be in-flight simultaneously, maximising
      // parallelism while bounding resource usage.
      mergeMap(async (batch) => {
        const batchId = `${batch[0]!.partition}@${batch[0]!.offset}+${batch.length}`;

        logger.debug({ batchId, size: batch.length }, 'processing batch');

        const result = await processBatch(batch, transformers, env);

        // Publish output + DLQ first; only commit offsets if both sends succeed.
        // If publish throws, the exception surfaces to mergeMap's error handler
        // and offsets are NOT committed (at-least-once guarantee).
        await publishBatchResults(
          producer,
          env.KAFKA_OUTPUT_TOPIC,
          env.KAFKA_DLQ_TOPIC,
          result,
        );

        await commitResolvedOffsets(consumer, result.offsetsToCommit);

        logger.info(
          {
            batchId,
            size: batch.length,
            output: result.outputMessages.length,
            dlq: result.dlqMessages.length,
          },
          'batch committed',
        );
      }, env.RX_CONCURRENCY),
    )
    .subscribe({
      error: (err: unknown) => {
        logger.error({ err }, 'fatal pipeline error');
        process.exit(1);
      },
      complete: () => {
        logger.info('pipeline stream completed');
      },
    });

  logger.info(
    {
      inputTopic: env.KAFKA_INPUT_TOPIC,
      outputTopic: env.KAFKA_OUTPUT_TOPIC,
      dlqTopic: env.KAFKA_DLQ_TOPIC,
      groupId: env.KAFKA_GROUP_ID,
      batchSize: env.BATCH_SIZE,
      batchMaxWaitMs: env.BATCH_MAX_WAIT_MS,
      concurrency: env.RX_CONCURRENCY,
      pipelineSteps: env.PIPELINE_STEPS,
    },
    'analytics-transformer running',
  );
}

main().catch((err: unknown) => {
  logger.error({ err }, 'failed to start analytics-transformer');
  process.exit(1);
});
