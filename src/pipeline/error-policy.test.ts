import { describe, it, expect } from 'vitest';
import type { PipelineRecord } from '../types/message.js';
import type { Transformer } from './transformer.js';
import { processWithRetries } from './error-policy.js';
import { toDlqMessage } from './to-dlq-message.js';

function makeRecord(offset = '10'): PipelineRecord {
  return {
    topic: 'test.input',
    partition: 1,
    offset,
    key: 'k',
    payload: { eventType: 'click' },
    raw: {} as never,
  };
}

describe('processWithRetries', () => {
  it('returns ok:true immediately when transformer succeeds', async () => {
    const noop: Transformer = (r) => r;
    const res = await processWithRetries(makeRecord(), [noop], 3, 5);
    expect(res.ok).toBe(true);
  });

  it('retries exactly maxRetries times before giving up', async () => {
    let calls = 0;
    const alwaysFail: Transformer = () => { calls++; throw new Error('boom'); };
    const res = await processWithRetries(makeRecord(), [alwaysFail], 2, 5);
    expect(res.ok).toBe(false);
    expect(calls).toBe(3); // 1 initial + 2 retries
  });

  it('recovers if transformer succeeds within retry window', async () => {
    let calls = 0;
    const flakyStep: Transformer = (r) => {
      calls++;
      if (calls === 1) throw new Error('first fail');
      return r;
    };
    const res = await processWithRetries(makeRecord(), [flakyStep], 3, 5);
    expect(res.ok).toBe(true);
    expect(calls).toBe(2);
  });
});

describe('toDlqMessage', () => {
  it('includes error, offset, and partition in the DLQ payload', () => {
    const record = makeRecord('99');
    const error = new Error('bad data');
    const msg = toDlqMessage(record, error, 3);
    const payload = JSON.parse(msg.value) as Record<string, unknown>;
    expect(payload['error']).toBe('bad data');
    expect(payload['offset']).toBe('99');
    expect(payload['partition']).toBe(1);
    expect(payload['attempts']).toBe(3);
    expect(payload['sourceTopic']).toBe('test.input');
  });

  it('sets DLQ headers on the outbound message', () => {
    const msg = toDlqMessage(makeRecord(), new Error('x'), 1);
    expect(msg.headers?.['x-dlq-source-topic']).toBe('test.input');
    expect(msg.headers?.['x-dlq-partition']).toBe('1');
  });
});
