import type { OutboxExecutor, OutboxQueryResult } from '@hoshinotatsuya/outbox';
import { sql } from 'drizzle-orm';

import { sagaQuery } from './saga-query';

const answering = (answer: OutboxQueryResult | readonly OutboxQueryResult[]): OutboxExecutor => ({
  execute: async () => answer,
});

describe('sagaQuery: one statement, one result', () => {
  it('one result is returned as is', async () => {
    const one = { rows: [{ id: 'a' }], rowCount: 1 };
    await expect(sagaQuery(answering(one), sql`SELECT 1`)).resolves.toBe(one);
  });

  it('a list of results (several statements) is a refusal, not a result without rows', async () => {
    const list = [
      { rows: [], rowCount: 0 },
      { rows: [{ id: 'a' }], rowCount: 1 },
    ];
    await expect(sagaQuery(answering(list), sql`SELECT 1`)).rejects.toThrow(
      'pg-saga: the executor answered with 2 results: one statement per query is required',
    );
  });
});
