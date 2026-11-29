import type { timestamp } from 'drizzle-orm/pg-core';

/**
 * A `timestamptz` column in Date mode, as the consumer's drizzle-orm types it (0.45 or 1.0): the result of the last
 * `timestamp` overload (`timestamp(name, config)` on both lines) with the mode left open, which both lines resolve
 * to the Date builder. The published declarations therefore name no builder type of only one line.
 */
export type SagaTimeColumn = ReturnType<typeof timestamp>;
