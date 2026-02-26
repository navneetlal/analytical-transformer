import 'dotenv/config';
import { z } from 'zod';

const booleanFromString = z
  .string()
  .transform((v) => v.toLowerCase() === 'true')
  .or(z.boolean());

const envSchema = z.object({
  // Kafka connection
  KAFKA_BROKERS: z
    .string()
    .min(1)
    .transform((v) => v.split(',').map((b) => b.trim())),
  KAFKA_CLIENT_ID: z.string().min(1),
  KAFKA_GROUP_ID: z.string().min(1),

  // Topics
  KAFKA_INPUT_TOPIC: z.string().min(1),
  KAFKA_OUTPUT_TOPIC: z.string().min(1),
  KAFKA_DLQ_TOPIC: z.string().min(1),

  // Consumer behaviour
  KAFKA_FROM_BEGINNING: booleanFromString.default('true'),

  // TLS / SASL
  KAFKA_SSL: booleanFromString.default('false'),
  KAFKA_SASL_USERNAME: z.string().optional(),
  KAFKA_SASL_PASSWORD: z.string().optional(),

  // Pipeline
  PIPELINE_STEPS: z
    .string()
    .min(1)
    .transform((v) => v.split(',').map((s) => s.trim())),

  // Batching
  BATCH_SIZE: z.coerce.number().int().positive().default(100),
  BATCH_MAX_WAIT_MS: z.coerce.number().int().positive().default(2000),

  // Concurrency
  RX_CONCURRENCY: z.coerce.number().int().positive().default(4),

  // Retry / DLQ
  PROCESS_MAX_RETRIES: z.coerce.number().int().min(0).default(3),
  PROCESS_RETRY_BACKOFF_MS: z.coerce.number().int().positive().default(200),
});

export type Env = z.infer<typeof envSchema>;

function loadEnv(): Env {
  const result = envSchema.safeParse(process.env);
  if (!result.success) {
    const formatted = result.error.issues
      .map((i) => `  ${i.path.join('.')}: ${i.message}`)
      .join('\n');
    throw new Error(`Invalid environment configuration:\n${formatted}`);
  }
  return result.data;
}

export const env: Env = loadEnv();
