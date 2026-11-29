import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';

import { OutboxStore } from '@hoshinotatsuya/outbox';
import { sql } from 'drizzle-orm';

import { SagaAdmin } from '../admin/saga-admin';
import { identifier } from '../config/config-identifier';
import { sagaName } from '../config/config-name';
import { SAGA_DEFAULTS } from '../constants/saga-defaults.constant';
import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { sagaErrorText } from '../runtime/saga-error-text';
import { sagaOutput } from '../runtime/saga-output';
import { sagaValueText } from '../runtime/saga-value-text';
import type { SagaContext } from '../types/saga-context.type';
import type { SagaStuckCliIo } from './saga-stuck-cli-io.type';

/**
 * CLI for manual repair of stuck sagas:
 * - `list [--stalled-ms N]`: a report of stuck ones (oldest first); with `--stalled-ms`,
 *   of stalled active ones: have not moved for at least N ms (the delivery went DEAD);
 * - `show --id`: the instance and its journal;
 * - `retry --id [--note] [--context-patch <json> | --context-patch-file <path>] --outbox --command-type`:
 *   retry the compensation from the same step; a context patch is fields over the old ones
 *   (`SagaAdmin.retry`, `contextPatch`): if it got stuck on wrong business data, a retry
 *   without a patch will fail the same way. From a file when the data must not appear in the
 *   process list;
 * - `resolve --id --note`: mark it resolved;
 * - `stats [--since-ms N]`: a snapshot of sagas for a window (a day by default);
 * - `prune --older-than-ms N [--limit] --yes`: delete finished ones older than N ms.
 * `retry`/`resolve` with `--stalled-ms N` also act on a stalled active one (has not moved for ≥ N ms).
 * `--help`: help.
 *
 * `retry` and `resolve` without `--yes` change nothing: they print the instance and what
 * would be done. The database address comes from `SAGA_DATABASE_URL` or `DATABASE_URL`, not
 * from an argument: arguments are visible in the process list.
 *
 * Exit code: 0 done, 1 a database or state failure, 2 a wrong call.
 */
export const runSagaStuckCli = async (argv: readonly string[], io: SagaStuckCliIo): Promise<number> => {
  const USAGE =
    'saga-stuck <list|show|retry|resolve|stats|prune> --instances <table> --journal <table> ' +
    '[--outbox <table>] [--schema <schema>] [--command-type <type>] [--id <id>] [--note <reason>] ' +
    '[--context-patch <json-object> | --context-patch-file <path>] ' +
    '[--limit <n>] [--stalled-ms <ms>] [--since-ms <ms>] [--older-than-ms <ms>] [--yes]';
  const COMMANDS = ['list', 'show', 'retry', 'resolve', 'stats', 'prune'];
  let parsed: ReturnType<typeof parseArgs>;
  try {
    parsed = parseArgs({
      args: [...argv],
      allowPositionals: true,
      strict: true,
      options: {
        instances: { type: 'string' },
        journal: { type: 'string' },
        outbox: { type: 'string' },
        schema: { type: 'string' },
        'command-type': { type: 'string' },
        id: { type: 'string' },
        note: { type: 'string' },
        'context-patch': { type: 'string' },
        'context-patch-file': { type: 'string' },
        limit: { type: 'string' },
        'stalled-ms': { type: 'string' },
        'since-ms': { type: 'string' },
        'older-than-ms': { type: 'string' },
        yes: { type: 'boolean' },
        help: { type: 'boolean', short: 'h' },
      },
    });
  } catch (error) {
    io.stderr(
      `saga-stuck: ${sagaValueText((error as { message?: unknown } | null)?.message ?? error)}\n${USAGE}`,
    );
    return 2;
  }
  const { values, positionals } = parsed;
  const [command] = positionals;
  const str = (name: string): string | undefined =>
    typeof values[name] === 'string' ? (values[name] as string) : undefined;
  if (values.help === true) {
    io.stdout(USAGE);
    return 0;
  }
  if (positionals.length !== 1 || !COMMANDS.includes(command ?? '')) {
    io.stderr(`saga-stuck: the command must be one of ${COMMANDS.join(', ')}\n${USAGE}`);
    return 2;
  }
  /**
   * An integer ≥ 1 strictly in digits: `Number('1e3')` and `Number('0x10')` are integers too,
   * but an operator who typed them meant something else. Each value has its own ceiling.
   */
  const count = (name: string, fallback: number | undefined, max: number): number | undefined | null => {
    const text = str(name);
    if (text === undefined) {
      return fallback;
    }
    const value = /^[1-9][0-9]*$/.test(text) ? Number(text) : Number.NaN;
    if (!Number.isSafeInteger(value) || value > max) {
      io.stderr(`saga-stuck: --${name} must be an integer from 1 to ${max} in digits, got ${text}`);
      return null;
    }
    return value;
  };
  const instances = str('instances');
  const journal = str('journal');
  if (instances === undefined || journal === undefined) {
    io.stderr(`saga-stuck: --instances and --journal are required\n${USAGE}`);
    return 2;
  }
  const id = str('id');
  if (['show', 'retry', 'resolve'].includes(command ?? '') && (id === undefined || id.length === 0)) {
    io.stderr(`saga-stuck: ${String(command)} requires a non-empty --id`);
    return 2;
  }
  // Table names, the schema and the command type are checked before connecting: a wrong name is a wrong
  // call (code 2), not a database failure (code 1).
  try {
    identifier('instances', instances);
    identifier('journal', journal);
    for (const name of ['outbox', 'schema'] as const) {
      if (str(name) !== undefined) {
        identifier(name, str(name));
      }
    }
    if (str('command-type') !== undefined) {
      sagaName('command-type', str('command-type'));
    }
  } catch (error) {
    io.stderr(`saga-stuck: ${sagaErrorText(error)}`);
    return 2;
  }
  const note = str('note');
  if (command === 'resolve' && (note === undefined || note.trim().length === 0)) {
    io.stderr('saga-stuck: resolve requires a reason --note');
    return 2;
  }
  const outboxTable = str('outbox');
  if (command === 'retry' && outboxTable === undefined) {
    io.stderr('saga-stuck: retry requires --outbox (the compensation command is written to it)');
    return 2;
  }
  if (command === 'retry' && str('command-type') === undefined) {
    // A guessed default type with custom orchestrator eventTypes goes
    // DEAD, and the instance stays compensating forever.
    io.stderr(
      'saga-stuck: retry requires --command-type (the orchestrator command type, eventTypes.command)',
    );
    return 2;
  }
  // The context patch is checked before connecting: a wrong patch is a wrong call (code 2).
  const patchText = str('context-patch');
  const patchFile = str('context-patch-file');
  let contextPatch: SagaContext | undefined;
  if (patchText !== undefined || patchFile !== undefined) {
    if (command !== 'retry') {
      io.stderr('saga-stuck: --context-patch and --context-patch-file are for retry only');
      return 2;
    }
    if (patchText !== undefined && patchFile !== undefined) {
      io.stderr('saga-stuck: --context-patch or --context-patch-file, one of the two');
      return 2;
    }
    let source: string;
    try {
      source = patchText ?? (await (io.readFile ?? ((path) => readFile(path, 'utf8')))(patchFile as string));
    } catch (error) {
      io.stderr(`saga-stuck: --context-patch-file could not be read: ${sagaErrorText(error)}`);
      return 2;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(source);
    } catch (error) {
      io.stderr(`saga-stuck: the context patch is not JSON: ${sagaErrorText(error)}`);
      return 2;
    }
    // An object with fields: an array, a primitive, null and an empty object are not a patch.
    if (
      typeof parsed !== 'object' ||
      parsed === null ||
      Array.isArray(parsed) ||
      Object.keys(parsed).length === 0
    ) {
      io.stderr('saga-stuck: the context patch must be a JSON object with at least one field');
      return 2;
    }
    try {
      contextPatch = sagaOutput('the context patch', parsed);
    } catch (error) {
      io.stderr(`saga-stuck: ${sagaErrorText(error)}`);
      return 2;
    }
  }
  // The duration ceiling is the same as the API's (`durationMs`): an own one here
  // would drift from it (the CLI would accept a duration the admin refuses).
  const limit = count('limit', command === 'prune' ? 5_000 : 100, SAGA_LIMIT.listLimit);
  const stalledForMs = count('stalled-ms', undefined, SAGA_LIMIT.durationMaxMs);
  const sinceMs = count('since-ms', 24 * 60 * 60 * 1000, SAGA_LIMIT.durationMaxMs);
  const olderThanMs = count('older-than-ms', undefined, SAGA_LIMIT.durationMaxMs);
  if (
    limit === null ||
    limit === undefined ||
    stalledForMs === null ||
    sinceMs === null ||
    sinceMs === undefined ||
    olderThanMs === null
  ) {
    return 2;
  }
  if (command === 'prune' && olderThanMs === undefined) {
    io.stderr('saga-stuck: prune requires --older-than-ms (finished ones older than it are deleted)');
    return 2;
  }
  const stalled = stalledForMs === undefined ? {} : { stalledForMs };
  const url = io.env.SAGA_DATABASE_URL ?? io.env.DATABASE_URL;
  if (url === undefined || url.length === 0) {
    io.stderr('saga-stuck: the database address goes in SAGA_DATABASE_URL or DATABASE_URL');
    return 2;
  }
  const schema = str('schema');
  const tables = { instances, journal, ...(schema === undefined ? {} : { schema }) };
  let connection: Awaited<ReturnType<SagaStuckCliIo['connect']>>;
  try {
    connection = await io.connect(url);
  } catch (error) {
    io.stderr(`saga-stuck: connection failed: ${sagaErrorText(error)}`);
    return 1;
  }
  try {
    const commandType = str('command-type');
    // The outbox is needed only by retry: the other commands get no nonexistent placeholder
    // table: its absence must not mean anything.
    const admin = new SagaAdmin({
      db: connection.executor,
      // The ceilings of the repair transaction are the same as the saga runner's: retry/resolve wait
      // for the instance row no longer than lockTimeoutMs (instead of hanging behind a running
      // step), and a session abandoned in a frozen network does not hold the row longer than
      // the idle ceiling.
      transaction: (work) =>
        connection.transaction(async (tx) => {
          await tx.execute(
            sql`SELECT set_config('lock_timeout', ${`${SAGA_DEFAULTS.lockTimeoutMs}ms`}, true),
                       set_config('idle_in_transaction_session_timeout', ${`${SAGA_DEFAULTS.idleInTransactionTimeoutMs}ms`}, true)`,
          );
          return await work(tx);
        }),
      ...(outboxTable === undefined
        ? {}
        : {
            outbox: new OutboxStore(connection.executor, {
              table: outboxTable,
              ...(schema === undefined ? {} : { schema }),
            }),
          }),
      tables,
      ...(commandType === undefined ? {} : { commandEventType: commandType }),
    });
    if (command === 'stats') {
      for (const row of await admin.stats(new Date(Date.now() - sinceMs))) {
        io.stdout(JSON.stringify(row));
      }
      return 0;
    }
    if (command === 'prune') {
      const before = new Date(Date.now() - (olderThanMs as number));
      if (values.yes !== true) {
        io.stdout(
          `prune: nothing deleted; add --yes (finished ones before ${before.toISOString()} will be deleted)`,
        );
        return 0;
      }
      io.stdout(`prune: deleted ${await admin.prune(before, limit)}`);
      return 0;
    }
    if (command === 'list') {
      const report =
        stalledForMs === undefined
          ? await admin.stuckReport(limit)
          : await admin.stalledReport(stalledForMs, limit);
      for (const item of report) {
        io.stdout(JSON.stringify(item));
      }
      io.stdout(
        `${stalledForMs === undefined ? 'stuck' : 'stalled'}: ${report.length}${
          report.length === limit ? ' (hit --limit)' : ''
        }`,
      );
      return 0;
    }
    const shown = await admin.show(id as string);
    if (shown === null) {
      io.stderr(`saga-stuck: no instance ${String(id)}`);
      return 1;
    }
    if (command !== 'show' && !SagaAdmin.eligible(shown.instance, new Date(), stalledForMs)) {
      // Without --yes too: do not promise "add --yes" for something --yes will refuse.
      io.stderr(
        `saga-stuck: ${String(command)}: instance ${String(id)} is in state ${shown.instance.status}; ` +
          'stuck, blocked or stalled (--stalled-ms) is required',
      );
      return 1;
    }
    if (command === 'show' || values.yes !== true) {
      io.stdout(JSON.stringify(shown.instance));
      for (const entry of shown.journal) {
        io.stdout(JSON.stringify(entry));
      }
      if (contextPatch !== undefined) {
        // Keys, not values: values are business data, they do not belong in the output.
        io.stdout(`${String(command)}: context patch, fields ${Object.keys(contextPatch).join(', ')}`);
      }
      if (command !== 'show') {
        io.stdout(`${String(command)}: nothing changed; add --yes`);
      }
      return 0;
    }
    if (command === 'retry') {
      await admin.retry(id as string, note ?? null, {
        ...stalled,
        ...(contextPatch === undefined ? {} : { contextPatch }),
      });
      io.stdout(`retry: the instance ${String(id)} step was queued again`);
    } else {
      await admin.resolve(id as string, note as string, stalled);
      io.stdout(`resolve: instance ${String(id)} marked resolved`);
    }
    return 0;
  } catch (error) {
    io.stderr(`saga-stuck: ${sagaErrorText(error)}`);
    return 1;
  } finally {
    await connection.close().catch(() => undefined);
  }
};
