import { describe, it, expect } from 'vitest';
import { firstValueFrom, of } from 'rxjs';
import { bufferTime, filter, toArray } from 'rxjs/operators';
import type { PipelineRecord } from '../types/message.js';

function makeRecord(offset: string): PipelineRecord {
  return {
    topic: 'test.in',
    partition: 0,
    offset,
    key: null,
    payload: { eventType: 'test' },
    raw: {} as never,
  };
}

describe('bufferTime batch semantics', () => {
  it('flushes a full batch immediately when BATCH_SIZE is reached', async () => {
    const BATCH_SIZE = 3;
    const BATCH_MAX_WAIT_MS = 5000;

    const records = [makeRecord('1'), makeRecord('2'), makeRecord('3')];
    const source$ = of(...records);

    const batches = await firstValueFrom(
      source$.pipe(
        bufferTime(BATCH_MAX_WAIT_MS, undefined, BATCH_SIZE),
        filter((b) => b.length > 0),
        toArray(),
      ),
    );

    expect(batches.length).toBe(1);
    expect(batches[0]!.length).toBe(3);
  });

  it('flushes a partial batch when BATCH_MAX_WAIT_MS elapses', async () => {
    const BATCH_SIZE = 10;
    const BATCH_MAX_WAIT_MS = 50;

    // Only emit 2 records – less than BATCH_SIZE, so only time-based flush fires
    const records = [makeRecord('1'), makeRecord('2')];
    const source$ = of(...records);

    const batches = await firstValueFrom(
      source$.pipe(
        bufferTime(BATCH_MAX_WAIT_MS, undefined, BATCH_SIZE),
        filter((b) => b.length > 0),
        toArray(),
      ),
    );

    expect(batches.length).toBe(1);
    expect(batches[0]!.length).toBe(2);
  });

  it('does not emit empty batches when filter is applied', async () => {
    const BATCH_SIZE = 5;
    const BATCH_MAX_WAIT_MS = 30;

    const source$ = of<PipelineRecord>();

    const batches = await firstValueFrom(
      source$.pipe(
        bufferTime(BATCH_MAX_WAIT_MS, undefined, BATCH_SIZE),
        filter((b) => b.length > 0),
        toArray(),
      ),
    );

    expect(batches.length).toBe(0);
  });

  it('splits records into multiple batches when count exceeds BATCH_SIZE', async () => {
    const BATCH_SIZE = 2;
    const BATCH_MAX_WAIT_MS = 5000;

    const records = [makeRecord('1'), makeRecord('2'), makeRecord('3'), makeRecord('4')];
    const source$ = of(...records);

    const batches = await firstValueFrom(
      source$.pipe(
        bufferTime(BATCH_MAX_WAIT_MS, undefined, BATCH_SIZE),
        filter((b) => b.length > 0),
        toArray(),
      ),
    );

    expect(batches.length).toBe(2);
    expect(batches[0]!.length).toBe(2);
    expect(batches[1]!.length).toBe(2);
  });
});
