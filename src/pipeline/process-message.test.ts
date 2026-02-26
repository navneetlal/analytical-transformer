import { describe, it, expect, vi } from 'vitest';
import type { PipelineRecord } from '../types/message.js';
import { processMessage } from './process-message.js';
import type { Transformer } from './transformer.js';

function makeRecord(payload: unknown = { eventType: 'test' }): PipelineRecord {
  return {
    topic: 'analytics.raw',
    partition: 0,
    offset: '42',
    key: 'key-1',
    payload,
    raw: {} as never,
  };
}

describe('processMessage', () => {
  const envConfig = { PROCESS_MAX_RETRIES: 2, PROCESS_RETRY_BACKOFF_MS: 10 };

  it('returns ok:true when all transformers succeed', async () => {
    const addField: Transformer = (r) => ({ ...r, payload: { ...(r.payload as object), added: true } });
    const result = await processMessage(makeRecord(), [addField], envConfig);
    expect(result.ok).toBe(true);
    if (result.ok) {
      const parsed = JSON.parse(result.outbound.value) as Record<string, unknown>;
      expect(parsed['added']).toBe(true);
    }
  });

  it('returns ok:false after exhausting retries', async () => {
    const alwaysFail: Transformer = () => { throw new Error('step failed'); };
    const result = await processMessage(makeRecord(), [alwaysFail], envConfig);
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.message).toBe('step failed');
      expect(result.attempts).toBe(3); // 1 initial + 2 retries
    }
  });

  it('succeeds on second attempt if first fails', async () => {
    let calls = 0;
    const flakyTransformer: Transformer = (r) => {
      calls++;
      if (calls < 2) throw new Error('transient');
      return r;
    };
    const result = await processMessage(makeRecord(), [flakyTransformer], envConfig);
    expect(result.ok).toBe(true);
    expect(calls).toBe(2);
  });

  it('preserves message key in outbound message', async () => {
    const identity: Transformer = (r) => r;
    const result = await processMessage(makeRecord(), [identity], envConfig);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.outbound.key).toBe('key-1');
  });

  it('runs transformers in order', async () => {
    const order: number[] = [];
    const step1: Transformer = (r) => { order.push(1); return r; };
    const step2: Transformer = (r) => { order.push(2); return r; };
    const step3: Transformer = (r) => { order.push(3); return r; };
    await processMessage(makeRecord(), [step1, step2, step3], envConfig);
    expect(order).toEqual([1, 2, 3]);
  });
});
