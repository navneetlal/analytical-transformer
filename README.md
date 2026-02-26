# analytics-transformer

A Node.js + TypeScript microservice that consumes Kafka messages, processes them through a pluggable RxJS pipeline, and publishes results to an output topic. Failed messages are routed to a Dead-Letter Queue (DLQ) after configurable retries.

---

## Features

- **Consumer group isolation** — multiple replicas share work; each partition is owned by exactly one replica.
- **Pluggable pipeline** — drop `.ts` files into `src/functions/`, configure execution order via `PIPELINE_STEPS`.
- **Batched processing** — configurable count/time flush (`BATCH_SIZE` + `BATCH_MAX_WAIT_MS`).
- **Maximum parallelism** — RxJS `mergeMap` with `RX_CONCURRENCY` concurrent batches.
- **At-least-once delivery** — offsets are committed only after successful output or DLQ publish.
- **Dead-Letter Queue** — messages that fail after `PROCESS_MAX_RETRIES` are forwarded to `KAFKA_DLQ_TOPIC` with full failure metadata.
- **Graceful shutdown** — `SIGTERM`/`SIGINT` drains in-flight batches before disconnecting.

---

## Quick start

```bash
# 1. Copy env template and fill in your values
cp .env.example .env

# 2. Install dependencies
npm install

# 3. Start in development (with file-watcher reload)
npm run dev

# 4. Typecheck
npm run typecheck

# 5. Run tests
npm test
```

---

## Environment variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `KAFKA_BROKERS` | yes | — | Comma-separated `host:port` list |
| `KAFKA_CLIENT_ID` | yes | — | Identifies this service to the broker |
| `KAFKA_GROUP_ID` | yes | — | Consumer group (same across replicas) |
| `KAFKA_INPUT_TOPIC` | yes | — | Topic to consume from |
| `KAFKA_OUTPUT_TOPIC` | yes | — | Topic to publish transformed messages to |
| `KAFKA_DLQ_TOPIC` | yes | — | Topic to route failed messages to |
| `KAFKA_FROM_BEGINNING` | no | `true` | Reset to earliest offset when no committed offset exists |
| `KAFKA_SSL` | no | `false` | Enable TLS |
| `KAFKA_SASL_USERNAME` | no | — | SASL plain username (requires `KAFKA_SSL=true`) |
| `KAFKA_SASL_PASSWORD` | no | — | SASL plain password |
| `PIPELINE_STEPS` | yes | — | Ordered, comma-separated function names (e.g. `validate,enrich,normalize`) |
| `BATCH_SIZE` | no | `100` | Flush batch when this many messages accumulate |
| `BATCH_MAX_WAIT_MS` | no | `2000` | Flush batch after this many ms even if not full |
| `RX_CONCURRENCY` | no | `4` | Max concurrent batches in-flight via `mergeMap` |
| `PROCESS_MAX_RETRIES` | no | `3` | Retry attempts per message before DLQ |
| `PROCESS_RETRY_BACKOFF_MS` | no | `200` | Base backoff in ms (doubles each retry) |

---

## Adding a pipeline function

1. Create `src/functions/my-step.ts`:

```ts
import type { PipelineRecord } from '../types/message.js';

export default async function myStep(record: PipelineRecord): Promise<PipelineRecord> {
  // transform record.payload here
  return record;
}
```

2. Add `my-step` to `PIPELINE_STEPS` in `.env`:

```
PIPELINE_STEPS=validate,my-step,enrich,normalize
```

3. Restart the service. Unknown step names cause an immediate startup failure.

---

## Batching semantics

A batch is flushed when **either** condition is met first:

- **Count trigger**: `BATCH_SIZE` messages have accumulated.
- **Time trigger**: `BATCH_MAX_WAIT_MS` has elapsed (partial batch, including 1 message).

This means low-traffic periods (e.g. 4 messages then silence for 30 minutes) will flush after `BATCH_MAX_WAIT_MS`. No messages are silently dropped or held indefinitely.

---

## Dead-Letter Queue

When a message fails all retry attempts, it is forwarded to `KAFKA_DLQ_TOPIC` with a JSON payload:

```json
{
  "error": "validate: missing field \"eventType\"",
  "stack": "Error: ...",
  "attempts": 4,
  "sourceTopic": "analytics.raw",
  "partition": 2,
  "offset": "1091",
  "timestamp": "2026-02-26T10:00:00.000Z",
  "originalKey": "user-42",
  "originalPayload": { ... }
}
```

Headers `x-dlq-source-topic`, `x-dlq-partition`, `x-dlq-offset`, and `x-dlq-error` are also set for quick filtering.

**Replaying DLQ messages**: consume `KAFKA_DLQ_TOPIC`, extract `originalPayload`, and produce it back to `KAFKA_INPUT_TOPIC` after fixing the root cause.

---

## Horizontal scaling

- Run multiple replicas with the **same** `KAFKA_GROUP_ID`.
- Each replica is assigned a unique subset of partitions by Kafka's group coordinator.
- Effective throughput is bounded by `min(partition_count, replica_count) × throughput_per_replica`.
- Rule of thumb: partition count ≥ maximum expected replica count × 2.

---

## Concurrency limits

```
effective_throughput ≈ RX_CONCURRENCY × avg_messages_per_batch × (1000 / avg_batch_processing_ms)
```

Increase `RX_CONCURRENCY` and `BATCH_SIZE` together for higher throughput. Monitor consumer lag with `kafka-consumer-groups.sh` to determine if you need more partitions or replicas.
