import { sql } from 'drizzle-orm';

import { SagaStepTimeoutError } from '../errors/saga-step-timeout.error';
import type { SagaStepBudget } from '../types/saga-step-budget.type';
import { sagaBudgetedTransaction } from './saga-budgeted-transaction';
import { sagaStatementCeilingSql } from './saga-statement-ceiling-sql';

/**
 * A transaction for local step code that closes together with the step:
 * after `close()` any access to it is refused BEFORE touching the connection.
 *
 * A step abandoned by a timeout (deaf to the signal) keeps executing: JS
 * does not interrupt a started call. Its transaction has been rolled back by the orchestrator by then,
 * and the connection is already in the pool. The `sagaTransactionRunner` runner
 * (`transactionKeepingFailure` of pg-runtime) refuses such a query on the
 * connection itself, but an own `deps.transaction` (for example, drizzle `db.transaction`)
 * does not: the query would go past the transaction (as an autocommit) or into the transaction
 * of the next owner of the connection, and the step effect, recorded as failed, would land in
 * the database: a retry would write it a second time.
 *
 * The ceiling of a step query is the REST of the step budget (`budget`): before every query
 * of the step transaction `statement_timeout` is set to what is left until the step
 * ceiling (`sagaBudgetedTransaction`). Nothing left: refused with a step timeout before
 * sending.
 *
 * The fence is on the step transaction object ITSELF: objects obtained from it
 * before the step ended (a nested transaction, a prepared query, a builder)
 * it does not close: only the runner's connection protection closes them. Methods
 * are called on the object itself (or its shadow with a replaced session), not on
 * the wrapper: private fields (`#x`) do not see the wrapper.
 */
export const sagaFencedTransaction = <T extends object>(
  tx: T,
  step: string,
  budget: SagaStepBudget | null = null,
): { readonly tx: T; close(): void } => {
  let open = true;
  const closed = (property: PropertyKey): Error =>
    new Error(
      `pg-saga: step ${step} accessed the transaction (${String(property)}) after its end (a timeout, ` +
        'a delivery cancellation or a return): the step transaction is already closed, the connection is in the pool',
    );
  /** The rest of the budget in ms, or a refusal: the step is closed or the budget is exhausted. */
  const remaining = (property: PropertyKey): number => {
    if (!open) {
      throw closed(property);
    }
    const left = budget === null ? 0 : Math.floor(budget.deadline - performance.now());
    if (budget !== null && left < 1) {
      throw new SagaStepTimeoutError(budget.limitMs);
    }
    return left;
  };
  const shadow = budget === null ? null : sagaBudgetedTransaction(tx, remaining);
  const target: T = shadow ?? tx;
  // Not drizzle: the ceiling is set before every `execute` (the outbox transaction contract).
  const execute =
    budget !== null && shadow === null && typeof (tx as { execute?: unknown }).execute === 'function'
      ? async (...args: unknown[]): Promise<unknown> => {
          const run = (tx as unknown as { execute: (...args: unknown[]) => unknown }).execute.bind(tx);
          const left = remaining('execute');
          await run(sql.raw(sagaStatementCeilingSql(left)));
          if (!open) {
            throw closed('execute');
          }
          return await run(...args);
        }
      : null;
  const fenced = new Proxy(tx, {
    get(raw, property) {
      if (!open) {
        throw closed(property);
      }
      if (property === 'execute' && execute !== null) {
        return execute;
      }
      const value: unknown = Reflect.get(target, property, target);
      // A property of the instance itself (a replacement, a test spy) as is; prototype
      // methods bound to the object, not to the wrapper.
      if (typeof value !== 'function' || Object.hasOwn(raw, property)) {
        return value;
      }
      return (value as (...args: unknown[]) => unknown).bind(target);
    },
  });
  return {
    tx: fenced,
    close: () => {
      open = false;
    },
  };
};
