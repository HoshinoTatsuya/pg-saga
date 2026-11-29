import type { OutboxMessage } from '@hoshinotatsuya/outbox';

import { durationMs } from '../config/config-duration';
import { integer } from '../config/config-integer';
import { SAGA_JOURNAL_EVENT } from '../constants/saga-journal-event.constant';
import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SAGA_PHASE } from '../constants/saga-phase.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { sagaErrorText } from '../runtime/saga-error-text';
import { sagaMessageId } from '../runtime/saga-message-id';
import { sagaTimeAfter } from '../runtime/saga-time-after';
import { SagaStore } from '../store/saga-store';
import type { SagaInstance } from '../types/saga-instance.type';
import type { SagaMessageKey } from '../types/saga-message-key.type';
import type { SagaStallWatchDeps } from '../types/saga-stall-watch-deps.type';
import type { SagaStallWatchReport } from '../types/saga-stall-watch-report.type';

/**
 * The watch of active instances, run on a schedule (`runOnce`):
 *
 *  - `blocked`: the instance stands still, and the message it waits for EXACTLY by its
 *    address (the step command of its generation, phase, step and attempt, or the reply
 *    timer of a remote step) went DEAD in the outbox. The instance itself will never
 *    learn of it: it is moved to `blocked`, the journal gets `delivery-dead` with the id
 *    and the DEAD reason, the `blocked` hook fires. The message is looked up by its id (it is derived from the
 *    address and the incarnation), not by the instance: a DEAD of a past attempt or
 *    generation does not stop a live instance;
 *  - `stalled`: an active instance has not moved for longer than `stalledAfterMs`, and
 *    there is no DEAD of its message: the `stalled` hook, once per episode in the process.
 *    The watch does not retry: a live long step would otherwise start a second time.
 *
 * A pass takes `batchSize` motionless active ones around the circle (a cursor by the moment of the
 * last move and the id, in process memory): within several passes
 * all are checked. Moving to `blocked` is done by an own transaction under the row
 * lock and only if the instance still waits for the same address. There may be several
 * watches: the second one sees it already `blocked` and does nothing.
 */
export class SagaStallWatch {
  private readonly _store: SagaStore;

  private readonly _clock: () => Date;

  private readonly _stalledAfterMs: number;

  private readonly _blockAfterMs: number;

  private readonly _batchSize: number;

  /** The cursor of the pass around the circle: the last checked (move, id); `null` means from the start. */
  private _cursor: { readonly at: Date; readonly id: string } | null = null;

  /** The cursor of the `stalled` circle, separate from the `blocked` circle (they have different motionlessness thresholds). */
  private _stalledCursor: { readonly at: Date; readonly id: string } | null = null;
  /**
   * The `stalled` episodes already reported: the key is the instance, the address and the moment of the
   * move. `_reported` is the result of the previous full circle, `_round` is collected
   * in the current one; at the end of the circle the round becomes the result: those that moved are forgotten,
   * the memory is no larger than the number of motionless ones.
   */
  private _reported = new Set<string>();
  private _round = new Set<string>();

  public constructor(private readonly _deps: SagaStallWatchDeps) {
    this._store = new SagaStore(_deps.tables);
    this._clock = _deps.clock ?? ((): Date => new Date());
    this._stalledAfterMs = durationMs('stalledAfterMs', _deps.stalledAfterMs);
    this._blockAfterMs =
      _deps.blockAfterMs === undefined || _deps.blockAfterMs === 0
        ? 0
        : durationMs('blockAfterMs', _deps.blockAfterMs);
    this._batchSize = integer('batchSize', _deps.batchSize ?? 100, 1);
    if (this._batchSize > SAGA_LIMIT.listLimit) {
      throw new SagaConfigError('batchSize', `no more than ${SAGA_LIMIT.listLimit}`);
    }
    if (typeof (_deps.outbox as { deadLetters?: unknown } | undefined)?.deadLetters !== 'function') {
      throw new SagaConfigError(
        'outbox',
        'the watch needs an OutboxStore of the same database (deadLetters)',
      );
    }
  }

  /** One pass: `blocked` by the DEAD of the expected message, then the `stalled` episodes. */
  public async runOnce(now: Date = this._clock()): Promise<SagaStallWatchReport> {
    const candidates = await this._store.idleActive(
      this._deps.db,
      new Date(now.getTime() - this._blockAfterMs),
      this._cursor,
      this._batchSize,
    );
    const last = candidates.at(-1);
    // The end of the circle: the next pass starts from the beginning.
    this._cursor =
      last === undefined || candidates.length < this._batchSize
        ? null
        : { at: SagaStallWatch._lastMove(last), id: last.id };
    const awaited = new Map(candidates.map((instance) => [instance.id, SagaStallWatch._awaited(instance)]));
    const ids = [...awaited.values()].flatMap((pair) => [pair.command, pair.timer]);
    const dead =
      ids.length === 0
        ? new Map<string, OutboxMessage>()
        : new Map(
            (await this._deps.outbox.deadLetters({ ids }, ids.length)).map((message) => [
              message.id,
              message,
            ]),
          );
    const blocked: string[] = [];
    for (const instance of candidates) {
      const pair = awaited.get(instance.id);
      const message =
        pair === undefined ? undefined : (dead.get(pair.command) ?? dead.get(pair.timer) ?? undefined);
      if (message !== undefined && (await this._block(instance, message))) {
        blocked.push(instance.id);
      }
    }
    return { checked: candidates.length, blocked, stalled: await this._stalled(now, new Set(blocked)) };
  }

  /** Move to `blocked` if the instance under the lock still waits for the same address. */
  private async _block(seen: SagaInstance, message: OutboxMessage): Promise<boolean> {
    const phase = seen.status === SAGA_STATUS.running ? SAGA_PHASE.execute : SAGA_PHASE.compensate;
    const step = seen.steps[seen.stepIndex] ?? `#${seen.stepIndex}`;
    const error = message.lastError === null ? null : sagaErrorText(message.lastError);
    const done = await this._deps.transaction(async (tx) => {
      const instance = await this._store.lock(tx, seen.id);
      if (
        instance === null ||
        instance.status !== seen.status ||
        instance.generation !== seen.generation ||
        instance.stepIndex !== seen.stepIndex ||
        instance.attempt !== seen.attempt ||
        instance.incarnation !== seen.incarnation
      ) {
        return false;
      }
      const at = sagaTimeAfter(this._clock(), instance);
      await this._store.update(
        tx,
        instance.id,
        {
          status: SAGA_STATUS.blocked,
          stepIndex: instance.stepIndex,
          attempt: instance.attempt,
          generation: instance.generation,
          context: instance.context,
          failure: instance.failure,
          lastError: error ?? instance.lastError,
          finishedAt: null,
        },
        at,
      );
      await this._store.append(
        tx,
        instance.id,
        [
          {
            event: SAGA_JOURNAL_EVENT.deliveryDead,
            phase,
            stepIndex: instance.stepIndex,
            step: instance.steps[instance.stepIndex] ?? null,
            attempt: instance.attempt,
            generation: instance.generation,
            detail: sagaErrorText(`${message.eventType} ${message.id}: ${error ?? 'no reason'}`),
          },
        ],
        at,
      );
      return true;
    });
    if (done) {
      this._call('blocked', () =>
        this._deps.metrics?.blocked?.({
          saga: seen.name,
          sagaId: seen.id,
          step,
          phase,
          attempt: seen.attempt,
          messageId: message.id,
          eventType: message.eventType,
          error,
        }),
      );
    }
    return done;
  }

  /**
   * New `stalled` episodes: previous ones (the same address and move moment) are not
   * repeated. The snapshot is `batchSize` motionless ones around the circle (a cursor), so with
   * more motionless ones than a snapshot each one is reported within several passes. An episode
   * counts as reported only if the hook did not fail: a failed one repeats on
   * the next pass.
   */
  private async _stalled(now: Date, skip: ReadonlySet<string>): Promise<string[]> {
    const stalled = await this._store.idleActive(
      this._deps.db,
      new Date(now.getTime() - this._stalledAfterMs),
      this._stalledCursor,
      this._batchSize,
    );
    const last = stalled.at(-1);
    const roundEnds = last === undefined || stalled.length < this._batchSize;
    this._stalledCursor = roundEnds ? null : { at: SagaStallWatch._lastMove(last), id: last.id };
    const fresh: string[] = [];
    for (const instance of stalled) {
      if (skip.has(instance.id)) {
        continue;
      }
      const lastMove = SagaStallWatch._lastMove(instance);
      const key = [
        instance.id,
        instance.generation,
        instance.status,
        instance.stepIndex,
        instance.attempt,
        lastMove.getTime(),
      ].join('\u001f');
      if (this._reported.has(key) || this._round.has(key)) {
        this._round.add(key);
        continue;
      }
      fresh.push(instance.id);
      const told = this._call('stalled', () =>
        this._deps.metrics?.stalled?.({
          saga: instance.name,
          sagaId: instance.id,
          status: instance.status,
          step: instance.steps[instance.stepIndex] ?? `#${instance.stepIndex}`,
          attempt: instance.attempt,
          stalledForMs: Math.max(0, now.getTime() - lastMove.getTime()),
        }),
      );
      if (told) {
        this._round.add(key);
      }
    }
    if (roundEnds) {
      this._reported = this._round;
      this._round = new Set();
    }
    return fresh;
  }

  /** Call an observation hook; `false` means the hook failed (the failure goes to the log, the watch does not break). */
  private _call(kind: string, hook: () => void): boolean {
    try {
      hook();
      return true;
    } catch (error) {
      try {
        this._deps.logger?.warn(`[pg-saga] watch hook ${kind} failed: ${sagaErrorText(error)}`);
      } catch {
        // Observation has no right to break the watch.
      }
      return false;
    }
  }

  /** The ids of messages the instance waits for by its address: the step command and the reply timer. */
  private static _awaited(instance: SagaInstance): { command: string; timer: string } {
    const key: SagaMessageKey = {
      sagaId: instance.id,
      incarnation: instance.incarnation,
      generation: instance.generation,
      phase: instance.status === SAGA_STATUS.running ? SAGA_PHASE.execute : SAGA_PHASE.compensate,
      stepIndex: instance.stepIndex,
      attempt: instance.attempt,
    };
    return { command: sagaMessageId.command(key), timer: sagaMessageId.timer(key) };
  }

  private static _lastMove(instance: SagaInstance): Date {
    return new Date(Math.max(instance.updatedAt.getTime(), instance.wakeAt?.getTime() ?? 0));
  }
}
