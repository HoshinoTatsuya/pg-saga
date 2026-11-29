import { OUTBOX_STATUS } from '@hoshinotatsuya/outbox';

import { identifier } from '../config/config-identifier';
import { sagaName } from '../config/config-name';
import { SAGA_AGGREGATE_TYPE } from '../constants/saga-aggregate-type.constant';
import { SAGA_EVENT_TYPE } from '../constants/saga-event-type.constant';
import { SAGA_PHASE } from '../constants/saga-phase.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { sagaValueText } from '../runtime/saga-value-text';
import type { SagaUpgradeSqlOptions } from '../types/saga-upgrade-sql-options.type';
import { SAGA_CHECK_SQL } from './saga-check-sql';
import { SAGA_LAST_MOVE_SQL } from './saga-last-move-sql';
import { sagaTableNamesOf } from './saga-table-names-of';

/**
 * SQL that upgrades IN-FLIGHT data of version 0.1.0 to 0.2.0: run it AFTER the rollout,
 * when no 0.1.0 replicas remain (they would keep writing the old way).
 * Idempotent; statements are separated by `--> statement-breakpoint`. On large volumes
 * run them ONE AT A TIME, each in its own transaction (not as one migration): each one
 * holds the locks of the rows it changes until its end, and saga deliveries
 * wait for the instance row no longer than `lockTimeoutMs`.
 *
 * 1. The `wake_at` of active instances, recomputed from the waiting outbox messages of exactly
 *    their address (generation, phase, step, attempt): the due time of a reply timer or a retry
 *    pause; for an immediate command NULL, as 0.2.0 writes. A message that
 *    was already delivered (`attempts > 0`) does not know the due time (its `next_attempt_at`
 *    became the relay retry time), and the `wake_at` of such an address is not changed. 0.1.0 did not write it (an instance waiting for its timer
 *    would look stalled in `stalledReport` and `stalledForMs` until the due time) and did not reset it
 *    (an instance whose reply was applied by a 0.1.0 replica would keep the timer due time of
 *    an already passed step and would not be visible as stalled until then).
 * 2. The `wake_at` of an active instance that no message of its address waits for
 *    is reset (the same second case: the delivery of the next step went
 *    DEAD, and the due time was left from the previous one).
 * 3. The aggregates of waiting messages: 0.1.0 put the timer, the deferred command, the participant
 *    reply and the command to a participant (by default) into the instance aggregate: with
 *    FIFO per aggregate they would hold up the saga commands, and a command to a participant
 *    would hold up commands to other participants (`SAGA_AGGREGATE_TYPE`). A command to a participant without
 *    a step number in the service part (a foreign event) is not touched.
 *
 * The table schema before 0.4.0 (can be done before the 0.4.0 rollout: 0.3.0 replicas write only
 * allowed values):
 *
 * 4. The CHECK of instances (status, including `blocked`; step, attempt, generation)
 *    and of the journal (phase), `NOT VALID`, then `VALIDATE`: adding it does not hold the
 *    table under an exclusive lock while the rows are checked, and
 *    the check runs under `SHARE UPDATE EXCLUSIVE` (it does not stop writes).
 *    A row that violates the constraint makes `VALIDATE` fail (23514): fix it and
 *    repeat. If a constraint with this name already exists, adding it is skipped.
 * 5. The index `(status, last move, id)` for the stalled queries and the watch:
 *    `CREATE INDEX CONCURRENTLY IF NOT EXISTS`: OUTSIDE a transaction (a migration in
 *    a transaction fails on it). An interrupted build leaves the index
 *    `INVALID`: drop it (`DROP INDEX CONCURRENTLY`) and repeat.
 */
export const sagaUpgradeSql = (options: SagaUpgradeSqlOptions): string => {
  const schema = options?.schema === undefined ? undefined : identifier('schema', options.schema);
  const outboxSchema =
    options?.outboxSchema === undefined ? schema : identifier('outboxSchema', options.outboxSchema);
  const q = (name: string, inSchema: string | undefined): string =>
    inSchema === undefined ? `"${name}"` : `"${inSchema}"."${name}"`;
  const names = sagaTableNamesOf({
    instances: options?.instances,
    journal: options?.journal,
    ...(schema === undefined ? {} : { schema }),
    ...(options?.indexNames === undefined ? {} : { indexNames: options.indexNames }),
  } as never);
  const instances = q(identifier('instances', options?.instances), schema);
  const journal = q(names.journal, schema);
  const outbox = q(identifier('outbox', options?.outbox), outboxSchema);
  const literal = (value: string): string => `'${value.replaceAll("'", "''")}'`;
  const n = (name: string): string => `"${name}"`;
  const types = { ...SAGA_EVENT_TYPE, ...options?.eventTypes };
  for (const [kind, type] of Object.entries(types)) {
    sagaName(`eventTypes.${kind}`, type);
  }
  const zone = options?.outboxNaiveTimeZone;
  if (zone !== undefined && (typeof zone !== 'string' || !/^[A-Za-z0-9_+\-/:]{1,64}$/.test(zone))) {
    throw new SagaConfigError(
      'outboxNaiveTimeZone',
      `a time zone name (Europe/Moscow, UTC), got ${sagaValueText(zone)}`,
    );
  }
  const due = zone === undefined ? 'o.next_attempt_at' : `(o.next_attempt_at AT TIME ZONE ${literal(zone)})`;
  const pending = literal(OUTBOX_STATUS.pending);
  const legacy = literal(SAGA_AGGREGATE_TYPE.command);
  const active = `(${literal(SAGA_STATUS.running)}, ${literal(SAGA_STATUS.compensating)})`;
  // Waiting (and currently delivered) timers and commands to the executor, by address.
  // A message carries a due time only while it has not been delivered (`attempts = 0`, otherwise
  // `next_attempt_at` is the relay retry time, not the saga's): an address with such a
  // message (`known` is false) does not change `wake_at`: written by 0.2.0 it is correct,
  // not written by 0.1.0 it is NULL, and idle time counts from the move. A due time is carried by a message
  // written as deferred (`next_attempt_at` later than the write): a reply timer and
  // a retry pause; for an immediate command 0.2.0 writes no due time (NULL).
  const carries = 'o.next_attempt_at > o.created_at';
  const awaited =
    'WITH m AS (\n' +
    "  SELECT o.payload->>'sagaId' AS saga_id, (o.payload->>'generation')::int AS generation,\n" +
    "         o.payload->>'phase' AS phase, (o.payload->>'stepIndex')::int AS step_index,\n" +
    `         (o.payload->>'attempt')::int AS attempt, max(${due}) FILTER (WHERE ${carries}) AS due,\n` +
    '         bool_and(o.attempts = 0) AS known\n' +
    `    FROM ${outbox} AS o\n` +
    `   WHERE o.status IN (${pending}, ${literal(OUTBOX_STATUS.dispatching)})\n` +
    `     AND o.event_type IN (${literal(types.timer)}, ${literal(types.command)})\n` +
    '   GROUP BY 1, 2, 3, 4, 5)\n';
  const sameAddress =
    'm.saga_id = i.id AND m.generation = i.generation AND m.step_index = i.step_index AND m.attempt = i.attempt\n' +
    `   AND m.phase = CASE WHEN i.status = ${literal(SAGA_STATUS.running)} THEN ${literal(SAGA_PHASE.execute)} ELSE ${literal(SAGA_PHASE.compensate)} END`;
  const ownId = (type: string, kind: string): string =>
    `UPDATE ${outbox} SET aggregate_type = ${literal(type)}, aggregate_id = id::text\n` +
    ` WHERE status = ${pending} AND aggregate_type = ${legacy} AND ${kind};`;
  return [
    `${awaited}UPDATE ${instances} AS i\n` +
      '   SET wake_at = m.due\n' +
      '  FROM m\n' +
      ` WHERE i.status IN ${active}\n` +
      `   AND ${sameAddress}\n` +
      '   AND m.known AND i.wake_at IS DISTINCT FROM m.due;',
    `${awaited}UPDATE ${instances} AS i\n` +
      '   SET wake_at = NULL\n' +
      ` WHERE i.status IN ${active} AND i.wake_at IS NOT NULL\n` +
      `   AND NOT EXISTS (SELECT 1 FROM m WHERE ${sameAddress});`,
    ownId(SAGA_AGGREGATE_TYPE.timer, `event_type = ${literal(types.timer)}`),
    ownId(
      SAGA_AGGREGATE_TYPE.deferred,
      `event_type = ${literal(types.command)} AND next_attempt_at > created_at`,
    ),
    ownId(SAGA_AGGREGATE_TYPE.reply, `event_type = ${literal(types.reply)}`),
    // A command to a participant goes to the aggregate of its step (`sagaRemoteAggregateType`),
    // the aggregate id stays the instance id.
    `UPDATE ${outbox} SET aggregate_type = ${literal(`${SAGA_AGGREGATE_TYPE.remote}:`)} || (payload->'sagaCommand'->>'stepIndex')\n` +
      ` WHERE status = ${pending} AND aggregate_type = ${legacy} AND payload->'sagaCommand' ? 'stepIndex'\n` +
      `   AND event_type NOT IN (${literal(types.command)}, ${literal(types.timer)}, ${literal(types.reply)});`,
    ...[
      [instances, n(names.instancesStateCheck), SAGA_CHECK_SQL.instancesState],
      [journal, n(names.journalPhaseCheck), SAGA_CHECK_SQL.journalPhase],
    ].flatMap(([table, constraint, expression]) => [
      'DO $saga$ BEGIN\n' +
        `  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = ${literal(table as string)}::regclass\n` +
        `                   AND conname = ${literal((constraint as string).slice(1, -1))}) THEN\n` +
        `    ALTER TABLE ${table} ADD CONSTRAINT ${constraint} CHECK (${expression}) NOT VALID;\n` +
        '  END IF;\nEND $saga$;',
      `ALTER TABLE ${table} VALIDATE CONSTRAINT ${constraint};`,
    ]),
    `CREATE INDEX CONCURRENTLY IF NOT EXISTS ${n(names.instancesMoveIdx)} ON ${instances} USING btree ("status",(${SAGA_LAST_MOVE_SQL}),"id");`,
  ]
    .join('\n--> statement-breakpoint\n')
    .concat('\n');
};
