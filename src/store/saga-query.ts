import type { OutboxExecutor, OutboxQueryResult } from '@hoshinotatsuya/outbox';
import type { SQL } from 'drizzle-orm';

/**
 * One saga query and its ONE result. `@hoshinotatsuya/outbox` 0.9 types `execute` as one result or a list
 * (drizzle-orm 1.0 types the raw answer of node-postgres that way: a text with several statements gives one
 * result per statement). Every saga query is one statement, so a list is a refusal, not a result without rows:
 * `rows` of a list is `undefined`, and "no rows" would read as "no instance" or "not updated".
 */
export async function sagaQuery(executor: OutboxExecutor, query: SQL): Promise<OutboxQueryResult> {
  const result = await executor.execute(query);
  if (!Array.isArray(result) && 'rows' in result) {
    return result;
  }
  throw new Error(
    `pg-saga: the executor answered with ${Array.isArray(result) ? `${result.length} results` : 'no result'}: one statement per query is required`,
  );
}
