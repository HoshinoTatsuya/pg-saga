import { sagaDate } from '../config/config-date';
import { durationMs } from '../config/config-duration';
import { integer } from '../config/config-integer';
import { SAGA_ACTIVE_STATUSES } from '../constants/saga-active-statuses.constant';
import { SAGA_AGGREGATE_TYPE } from '../constants/saga-aggregate-type.constant';
import { SAGA_JOURNAL_EVENT } from '../constants/saga-journal-event.constant';
import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SAGA_PHASE } from '../constants/saga-phase.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { SagaStateError } from '../errors/saga-state.error';
import { sagaErrorText } from '../runtime/saga-error-text';
import { sagaMessageId } from '../runtime/saga-message-id';
import { sagaOutput } from '../runtime/saga-output';
import { sagaTimeAfter } from '../runtime/saga-time-after';
import { SagaStore } from '../store/saga-store';
import type { SagaAdminDeps } from '../types/saga-admin-deps.type';
import type { SagaAdminMetrics } from '../types/saga-admin-metrics.type';
import type { SagaCommandPayload } from '../types/saga-command-payload.type';
import type { SagaInstance } from '../types/saga-instance.type';
import type { SagaJournalEntry } from '../types/saga-journal-entry.type';
import type { SagaListFilter } from '../types/saga-list-filter.type';
import type { SagaStats } from '../types/saga-stats.type';
import type { SagaStuckReportItem } from '../types/saga-stuck-report-item.type';

/**
 * Manual repair and snapshots: show an instance with its journal, a list, a report of
 * stuck ones, retry the compensation of a stuck one, mark it resolved,
 * delete finished ones by age. Repair does not need saga definitions: a manual
 * retry writes an ordinary compensation command, and the orchestrator executes it.
 */
export class SagaAdmin {
  private readonly _store: SagaStore;

  private readonly _clock: () => Date;

  public constructor(private readonly _deps: SagaAdminDeps) {
    this._store = new SagaStore(_deps.tables);
    this._clock = _deps.clock ?? ((): Date => new Date());
  }

  public async show(id: string): Promise<{ instance: SagaInstance; journal: SagaJournalEntry[] } | null> {
    const instance = await this._store.get(this._deps.db, id);
    return instance === null ? null : { instance, journal: await this._store.journalOf(this._deps.db, id) };
  }

  public async list(filter: SagaListFilter = {}): Promise<SagaInstance[]> {
    return await this._store.list(this._deps.db, filter);
  }

  /** A snapshot of sagas for metrics: active, stuck, started/finished since `since`, the age of the oldest. */
  public async stats(since: Date, now: Date = this._clock()): Promise<SagaStats[]> {
    if (!(since instanceof Date) || Number.isNaN(since.getTime()) || since.getTime() > now.getTime()) {
      throw new SagaConfigError('since', 'the window start must be a moment no later than now');
    }
    return await this._store.stats(this._deps.db, now, since);
  }

  /**
   * Waiting for a human, oldest first: stuck (`stuck`) and stopped on a DEAD
   * expected message (`blocked`): what broke, at which step and for how long it has been waiting.
   */
  public async stuckReport(limit = 100, now: Date = this._clock()): Promise<SagaStuckReportItem[]> {
    const stuck = await this._store.list(this._deps.db, {
      statuses: [SAGA_STATUS.stuck, SAGA_STATUS.blocked],
      limit,
    });
    return stuck.map((instance) => SagaAdmin._reportItem(instance, now));
  }

  /**
   * Active ones (running, compensating) that have not moved for at least `olderThanMs`,
   * oldest first. This shows a saga whose delivery went DEAD on an
   * infrastructure failure: it is not in `stuckReport`, and it will never move by itself.
   * The threshold must exceed the longest step with retry pauses: a live long step also
   * "does not move".
   */
  public async stalledReport(
    olderThanMs: number,
    limit = 100,
    now: Date = this._clock(),
  ): Promise<SagaStuckReportItem[]> {
    const threshold = durationMs('olderThanMs', olderThanMs);
    const stalled = await this._store.list(this._deps.db, {
      statuses: SAGA_ACTIVE_STATUSES,
      updatedBefore: new Date(now.getTime() - threshold),
      limit,
    });
    return stalled.map((instance) => SagaAdmin._reportItem(instance, now));
  }

  private static _retryDetail(
    note: string | null,
    patch: Readonly<Record<string, unknown>> | null,
  ): string | null {
    const keys = patch === null ? [] : Object.keys(patch);
    // An empty reason is its absence, not a "failure without a description" in the journal.
    const parts = [
      ...(note === null || note.trim().length === 0 ? [] : [note]),
      ...(keys.length === 0 ? [] : [`context patched: ${keys.join(', ')}`]),
    ];
    return parts.length === 0 ? null : sagaErrorText(parts.join('; '));
  }

  /** A hook after commit; its failure does not break the repair. */
  private _emit<K extends keyof SagaAdminMetrics>(
    kind: K,
    event: Parameters<NonNullable<SagaAdminMetrics[K]>>[0],
  ): void {
    try {
      (this._deps.metrics?.[kind] as ((e: unknown) => void) | undefined)?.call(this._deps.metrics, event);
    } catch {
      // Observation has no right to break a manual repair.
    }
  }

  /**
   * Whether `retry`/`resolve` will accept this instance now (`stalledForMs` is the
   * stalled threshold): the CLI checks this even without `--yes`, so as not to promise an action
   * that will be refused.
   */
  public static eligible(instance: SagaInstance, now: Date, stalledForMs?: number): boolean {
    return SagaAdmin._eligible(instance, now, stalledForMs);
  }

  private static _eligible(instance: SagaInstance, now: Date, stalledForMs: number | undefined): boolean {
    // A stuck one and one stopped on DEAD do not move by themselves: they need no idle threshold.
    if (instance.status === SAGA_STATUS.stuck || instance.status === SAGA_STATUS.blocked) {
      return true;
    }
    if (stalledForMs === undefined || !SAGA_ACTIVE_STATUSES.includes(instance.status)) {
      return false;
    }
    // One waiting for a retry pause or a reply timer is not stalled until the due time comes.
    const lastMove = Math.max(instance.updatedAt.getTime(), instance.wakeAt?.getTime() ?? 0);
    return now.getTime() - lastMove >= durationMs('stalledForMs', stalledForMs);
  }

  private static _reportItem(instance: SagaInstance, now: Date): SagaStuckReportItem {
    return {
      id: instance.id,
      saga: instance.name,
      version: instance.version,
      status: instance.status,
      step: instance.steps[instance.stepIndex] ?? `#${instance.stepIndex}`,
      attempt: instance.attempt,
      failure: instance.failure,
      lastError: instance.lastError,
      // The write was made by a replica with its clock ahead: idle time is never negative.
      stuckForMs: Math.max(
        0,
        now.getTime() - Math.max(instance.updatedAt.getTime(), instance.wakeAt?.getTime() ?? 0),
      ),
    };
  }

  /**
   * Retry a stuck instance from the same step: a new generation (messages of the
   * past generation are no longer applied), attempt 1, the command goes to the outbox
   * in the same transaction. `stuck` retries the compensation. `blocked` retries the step in the
   * phase in which the instance stopped (from the `delivery-dead` journal entry), without
   * an idle threshold: the instance does not move by itself.
   *
   * `stalledForMs` also retries a STALLED active instance (running or
   * compensating, has not moved for at least this long; see `stalledReport`):
   * the delivery of its command could have gone DEAD (an infrastructure failure on every
   * attempt), and the instance itself did not learn of it. The step is retried in its phase.
   * Without the option, or if the instance moved recently, it is refused: otherwise a live step
   * would start a second time in parallel.
   */
  public async retry(
    id: string,
    note: string | null = null,
    options: {
      readonly stalledForMs?: number;
      /**
       * A context patch before the retry (fields over the old ones): if it got stuck on
       * wrong business data, a retry without a patch will fail the same way. The changed
       * keys go to the journal.
       */
      readonly contextPatch?: object;
    } = {},
  ): Promise<void> {
    const patch =
      options.contextPatch === undefined
        ? null
        : sagaOutput('contextPatch of a manual retry', options.contextPatch);
    if (patch !== null && Object.keys(patch).length === 0) {
      // An empty patch (and null) is not "no patch": the journal and the hook would get "context patched".
      throw new SagaConfigError('contextPatch', 'an object with at least one field');
    }
    // Only the orchestrator knows the command type: a guessed `saga.command` with custom
    // eventTypes goes DEAD ("no handler"), and the instance stays
    // compensating forever, outside the stuck report and outside retries.
    const outbox = this._deps.outbox;
    if (outbox === undefined) {
      throw new SagaConfigError(
        'outbox',
        'a manual retry needs the outbox of the same database: the command is written to it',
      );
    }
    const eventType = this._deps.commandEventType;
    if (typeof eventType !== 'string' || eventType.length === 0) {
      throw new SagaConfigError(
        'commandEventType',
        'a manual retry needs the orchestrator command type (orchestrator.eventTypes.command)',
      );
    }
    if (options.stalledForMs !== undefined) {
      durationMs('stalledForMs', options.stalledForMs);
    }
    let retried = null as SagaInstance | null;
    await this._deps.transaction(async (tx) => {
      const instance = await this._store.lock(tx, id);
      // The time is taken after waiting for the row: the step that held it could have run for seconds.
      // The mark (updated_at, journal) is no earlier than the last move; the command due time
      // is by our own clock: clamping would carry into it the clock of a replica
      // that ran ahead, and the command would wait until real time caught up with it.
      const own = this._clock();
      const now = instance === null ? own : sagaTimeAfter(own, instance);
      if (instance === null || !SagaAdmin._eligible(instance, now, options.stalledForMs)) {
        throw new SagaStateError(id, instance?.status ?? null, 'retry');
      }
      retried = instance;
      const generation = integer('generation', instance.generation + 1, 1);
      const phase = await this._phaseOf(tx, instance);
      await this._store.update(
        tx,
        id,
        {
          status: phase === SAGA_PHASE.execute ? SAGA_STATUS.running : SAGA_STATUS.compensating,
          stepIndex: instance.stepIndex,
          attempt: 1,
          generation,
          context: patch === null ? instance.context : { ...instance.context, ...patch },
          failure: instance.failure,
          lastError: instance.lastError,
          finishedAt: null,
        },
        now,
      );
      await this._store.append(
        tx,
        id,
        [
          {
            event: SAGA_JOURNAL_EVENT.manualRetry,
            phase,
            stepIndex: instance.stepIndex,
            step: instance.steps[instance.stepIndex] ?? null,
            attempt: 1,
            generation,
            detail: SagaAdmin._retryDetail(note, patch),
          },
        ],
        now,
      );
      const address = {
        sagaId: id,
        generation,
        phase,
        stepIndex: instance.stepIndex,
        attempt: 1,
      };
      const payload: SagaCommandPayload = {
        commandId: sagaMessageId.command({ ...address, incarnation: instance.incarnation }),
        ...address,
      };
      await outbox.enqueue(
        tx,
        [
          {
            id: payload.commandId,
            aggregateType: SAGA_AGGREGATE_TYPE.command,
            aggregateId: id,
            eventType,
            payload,
          },
        ],
        own,
      );
    });
    if (retried !== null) {
      this._emit('manualRetry', {
        saga: retried.name,
        sagaId: retried.id,
        from: retried.status,
        stalled: SAGA_ACTIVE_STATUSES.includes(retried.status),
        contextPatched: patch !== null,
      });
    }
  }

  /**
   * The phase in which to retry the step: for `blocked`, where it stopped (the
   * `delivery-dead` entry of its generation), for the others, by the state. No entry
   * (the row was edited by hand): refused: a guessed phase would start the wrong thing.
   */
  private async _phaseOf(
    tx: Parameters<Parameters<SagaAdminDeps['transaction']>[0]>[0],
    instance: SagaInstance,
  ) {
    if (instance.status === SAGA_STATUS.running) {
      return SAGA_PHASE.execute;
    }
    if (instance.status !== SAGA_STATUS.blocked) {
      return SAGA_PHASE.compensate;
    }
    const entry = await this._store.lastEntry(
      tx,
      instance.id,
      SAGA_JOURNAL_EVENT.deliveryDead,
      instance.generation,
    );
    if (entry?.phase !== SAGA_PHASE.execute && entry?.phase !== SAGA_PHASE.compensate) {
      throw new SagaStateError(
        instance.id,
        instance.status,
        'retry (no delivery-dead entry of the generation: the phase is unknown)',
      );
    }
    return entry.phase;
  }

  /**
   * Mark a stuck instance as resolved by hand (`resolved`, final):
   * the reason is required: it stays in the journal.
   */
  public async resolve(
    id: string,
    note: string,
    options: { readonly stalledForMs?: number } = {},
  ): Promise<void> {
    if (typeof note !== 'string' || note.trim().length === 0) {
      throw new SagaConfigError('note', 'the resolution reason is required');
    }
    if (options.stalledForMs !== undefined) {
      durationMs('stalledForMs', options.stalledForMs);
    }
    let resolved = null as SagaInstance | null;
    await this._deps.transaction(async (tx) => {
      const instance = await this._store.lock(tx, id);
      const now = instance === null ? this._clock() : sagaTimeAfter(this._clock(), instance);
      if (instance === null || !SagaAdmin._eligible(instance, now, options.stalledForMs)) {
        throw new SagaStateError(id, instance?.status ?? null, 'resolve');
      }
      resolved = instance;
      await this._store.update(
        tx,
        id,
        {
          status: SAGA_STATUS.resolved,
          stepIndex: instance.stepIndex,
          attempt: instance.attempt,
          generation: instance.generation,
          context: instance.context,
          failure: instance.failure,
          lastError: instance.lastError,
          finishedAt: now,
        },
        now,
      );
      await this._store.append(
        tx,
        id,
        [
          {
            event: SAGA_JOURNAL_EVENT.manualResolve,
            phase: null,
            stepIndex: instance.stepIndex,
            step: instance.steps[instance.stepIndex] ?? null,
            attempt: instance.attempt,
            generation: instance.generation,
            detail: sagaErrorText(note),
          },
        ],
        now,
      );
    });
    if (resolved !== null) {
      this._emit('manualResolve', { saga: resolved.name, sagaId: resolved.id });
    }
  }

  /** Delete finished instances (`completed`, `compensated`, `resolved`) older than `before`, up to `limit`. */
  public async prune(before: Date, limit = 5_000): Promise<number> {
    sagaDate('before', before);
    const batch = integer('limit', limit, 1);
    if (batch > SAGA_LIMIT.listLimit) {
      throw new SagaConfigError('limit', `no more than ${SAGA_LIMIT.listLimit} per call`);
    }
    return await this._store.prune(this._deps.db, before, batch);
  }
}
