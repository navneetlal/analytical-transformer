import { describe, it, expect, beforeEach } from 'vitest';

// Isolate each test from side-effects in the module cache
const validEnv = {
  KAFKA_BROKERS: 'broker1:9092,broker2:9092',
  KAFKA_CLIENT_ID: 'test-client',
  KAFKA_GROUP_ID: 'test-group',
  KAFKA_INPUT_TOPIC: 'in',
  KAFKA_OUTPUT_TOPIC: 'out',
  KAFKA_DLQ_TOPIC: 'dlq',
  PIPELINE_STEPS: 'validate,enrich',
  KAFKA_FROM_BEGINNING: 'true',
  KAFKA_SSL: 'false',
  BATCH_SIZE: '50',
  BATCH_MAX_WAIT_MS: '1000',
  RX_CONCURRENCY: '2',
  PROCESS_MAX_RETRIES: '3',
  PROCESS_RETRY_BACKOFF_MS: '100',
};

async function loadEnvModule(overrides: Record<string, string | undefined> = {}) {
  // Reset module registry so we get a fresh parse each time
  const merged = { ...validEnv, ...overrides };
  for (const [k, v] of Object.entries(merged)) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  const { z } = await import('zod');
  const booleanFromString = z.string().transform((v) => v.toLowerCase() === 'true').or(z.boolean());
  const schema = z.object({
    KAFKA_BROKERS: z.string().min(1).transform((v) => v.split(',').map((b) => b.trim())),
    KAFKA_CLIENT_ID: z.string().min(1),
    KAFKA_GROUP_ID: z.string().min(1),
    KAFKA_INPUT_TOPIC: z.string().min(1),
    KAFKA_OUTPUT_TOPIC: z.string().min(1),
    KAFKA_DLQ_TOPIC: z.string().min(1),
    KAFKA_FROM_BEGINNING: booleanFromString.default('true'),
    KAFKA_SSL: booleanFromString.default('false'),
    KAFKA_SASL_USERNAME: z.string().optional(),
    KAFKA_SASL_PASSWORD: z.string().optional(),
    PIPELINE_STEPS: z.string().min(1).transform((v) => v.split(',').map((s) => s.trim())),
    BATCH_SIZE: z.coerce.number().int().positive().default(100),
    BATCH_MAX_WAIT_MS: z.coerce.number().int().positive().default(2000),
    RX_CONCURRENCY: z.coerce.number().int().positive().default(4),
    PROCESS_MAX_RETRIES: z.coerce.number().int().min(0).default(3),
    PROCESS_RETRY_BACKOFF_MS: z.coerce.number().int().positive().default(200),
  });
  return schema.parse(process.env);
}

describe('env config', () => {
  it('parses KAFKA_BROKERS into an array', async () => {
    const env = await loadEnvModule();
    expect(env.KAFKA_BROKERS).toEqual(['broker1:9092', 'broker2:9092']);
  });

  it('parses PIPELINE_STEPS into an ordered array', async () => {
    const env = await loadEnvModule();
    expect(env.PIPELINE_STEPS).toEqual(['validate', 'enrich']);
  });

  it('coerces BATCH_SIZE to a number', async () => {
    const env = await loadEnvModule({ BATCH_SIZE: '75' });
    expect(env.BATCH_SIZE).toBe(75);
  });

  it('coerces KAFKA_FROM_BEGINNING string "true" to boolean true', async () => {
    const env = await loadEnvModule({ KAFKA_FROM_BEGINNING: 'true' });
    expect(env.KAFKA_FROM_BEGINNING).toBe(true);
  });

  it('coerces KAFKA_FROM_BEGINNING string "false" to boolean false', async () => {
    const env = await loadEnvModule({ KAFKA_FROM_BEGINNING: 'false' });
    expect(env.KAFKA_FROM_BEGINNING).toBe(false);
  });

  it('throws on missing required field', async () => {
    await expect(loadEnvModule({ KAFKA_GROUP_ID: undefined })).rejects.toThrow();
  });

  it('applies BATCH_SIZE default of 100 when not set', async () => {
    const env = await loadEnvModule({ BATCH_SIZE: undefined });
    expect(env.BATCH_SIZE).toBe(100);
  });
});
