/**
 * A query that sets the transaction `statement_timeout` (is_local) to the rest of the step
 * budget `leftMs`, or keeps the step's own ceiling if that is smaller: a step
 * that set a short ceiling on its own query does not lose it (a cancellation by the
 * server, 57014, is a step timeout). `0` for the setting means "no ceiling", that is,
 * more than any remainder. The number is an integer of ms: the query text has no parameters
 * (the simple protocol, one round trip).
 */
export const sagaStatementCeilingSql = (leftMs: number): string => {
  const left = String(Math.max(1, Math.floor(leftMs)));
  return (
    "SELECT set_config('statement_timeout', (CASE WHEN own > 0 AND own < " +
    `${left} THEN own ELSE ${left} END)::text || 'ms', true) ` +
    "FROM (SELECT (extract(epoch FROM current_setting('statement_timeout')::interval) * 1000)::bigint AS own) AS ceiling"
  );
};
