import { OUTBOX_STATUS, type OutboxExecutor } from '@hoshinotatsuya/outbox';
import { sql } from 'drizzle-orm';

import { sagaQuery } from '../store/saga-query';
import { sagaTableRef } from '../store/saga-table-ref';

/**
 * By how many ms an UNDELIVERED event of the same outbox aggregate was written later than
 * `own` (the latest of them); `null` if there are none. The outbox FIFO per aggregate
 * orders events by `(created_at, id)`: a new event with an earlier
 * `created_at` (a replica with a lagging clock) or with the same one (a frozen clock,
 * the same millisecond) would get AHEAD of the waiting one: a refund would overtake a charge.
 * The server computes the difference: the parameter is cast to the column type the same way as when
 * writing the outbox (and for time without a zone), and reading does not depend on the driver parsers.
 */
export const sagaAggregateAheadMs = async (
  tx: OutboxExecutor,
  outbox: { readonly table: string; readonly schema: string | null },
  aggregate: { readonly type: string; readonly id: string },
  own: Date,
): Promise<number | null> => {
  const result = await sagaQuery(
    tx,
    sql`SELECT (EXTRACT(EPOCH FROM (max(created_at) - ${own})) * 1000)::float8 AS ahead
          FROM ${sagaTableRef(outbox.table, outbox.schema ?? undefined)}
         WHERE aggregate_type = ${aggregate.type} AND aggregate_id = ${aggregate.id}
           AND status IN (${OUTBOX_STATUS.pending}, ${OUTBOX_STATUS.dispatching})`,
  );
  const ahead = (result.rows[0] as { ahead?: unknown } | undefined)?.ahead;
  return ahead === null || ahead === undefined ? null : Number(ahead);
};
