import { sagaStatementCeilingSql } from './saga-statement-ceiling-sql';

/**
 * A shadow of the drizzle transaction for a step: the same object (by prototype), but the session has a
 * connection that before EVERY query sets `statement_timeout` to the
 * rest of the step budget (`remaining`, ms; when nothing is left it throws), unless the step's own
 * ceiling is shorter (`sagaStatementCeilingSql`). This way the ceiling applies to
 * `execute`, the builders (`tx.insert(...)`), a nested transaction:
 * everything that goes through the transaction session. Relational queries `tx.query.*`
 * keep the session from their construction: they get the whole step ceiling.
 *
 * Without the remaining-budget ceiling, a query started a moment before the step ceiling would run on the
 * server for the whole ceiling: cancelling the wait in the process does not stop the query,
 * ROLLBACK waits behind it, and recording the failure does not get the instance row in time:
 * the failure is not recorded, the step is retried on every delivery until DEAD. Cancelling from
 * another connection (`pg_cancel_backend`) does not work: behind a pooler in
 * transaction mode it may hit someone else's query, and it needs a free
 * connection, which there is none of under load.
 *
 * The setting is queued on the connection before the query (pg sends the queries of one
 * connection in order): there is no extra wait, and an aborted transaction
 * fails the query itself too. Not drizzle (no `session.client.query`): `null`.
 */
export const sagaBudgetedTransaction = <T extends object>(
  tx: T,
  remaining: (property: PropertyKey) => number,
): T | null => {
  const session = (tx as { session?: unknown }).session as
    | { readonly client?: { readonly query?: unknown }; readonly prepareQuery?: unknown }
    | undefined;
  const client = session?.client;
  if (typeof session?.prepareQuery !== 'function' || typeof client?.query !== 'function') {
    return null;
  }
  const query = (client.query as (...args: unknown[]) => unknown).bind(client);
  const limited: unknown = Object.create(client, {
    query: {
      value: (...args: unknown[]): unknown => {
        const left = remaining('query');
        const settled = query(sagaStatementCeilingSql(left));
        (settled as { catch?: (onRejected: () => undefined) => unknown } | undefined)?.catch?.(
          () => undefined,
        );
        return query(...args);
      },
    },
  });
  const shadowSession: unknown = Object.create(session, { client: { value: limited } });
  return Object.create(tx, { session: { value: shadowSession } }) as T;
};
