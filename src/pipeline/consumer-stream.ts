import { Observable } from 'rxjs';
import type { Consumer } from 'kafkajs';
import type { PipelineRecord } from '../types/message.js';
import { logger } from '../kafka/logger.js';

/**
 * Wraps a kafkajs consumer subscription into an RxJS Observable.
 * Each individual Kafka message is emitted as a PipelineRecord; batching
 * is handled downstream via RxJS bufferTime.
 *
 * The observable never completes on its own – use takeUntil with a shutdown
 * signal to tear it down gracefully.
 */
export function createConsumerStream(
  consumer: Consumer,
  topic: string,
  fromBeginning: boolean,
): Observable<PipelineRecord> {
  return new Observable<PipelineRecord>((subscriber) => {
    let running = true;

    consumer
      .subscribe({ topic, fromBeginning })
      .then(() => {
        return consumer.run({
          // autoCommit must be false to implement at-least-once semantics
          autoCommit: false,
          eachMessage: async ({ topic: t, partition, message, heartbeat }) => {
            if (!running) return;

            // Heartbeat keeps the consumer in the group during heavy processing
            await heartbeat();

            let payload: unknown;
            const raw = message.value?.toString() ?? '{}';
            try {
              payload = JSON.parse(raw);
            } catch {
              logger.warn(
                { topic: t, partition, offset: message.offset },
                'failed to parse message as JSON, forwarding raw string as payload',
              );
              payload = raw;
            }

            subscriber.next({
              topic: t,
              partition,
              offset: message.offset,
              key: message.key?.toString() ?? null,
              payload,
              raw: message,
            });
          },
        });
      })
      .catch((err: unknown) => subscriber.error(err));

    // Teardown: signal the eachMessage handler to stop emitting
    return () => {
      running = false;
    };
  });
}
