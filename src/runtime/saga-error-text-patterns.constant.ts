import { deepFreeze } from '../deep-freeze';

/** How a failure text is cleaned of SQL with parameters (see `sagaErrorText`). */
export const SAGA_ERROR_TEXT = {
  /** The depth of the `cause` chain: beyond it there are repeating wrappers, not the cause. */
  causeDepth: 5,
  /**
   * A driver wrapper over a query failure (`Failed query: <SQL>\nparams: <values>`):
   * its text carries the parameters of a business query, so the cause from `cause` is written.
   */
  queryWrapper: /^Failed query:/,
  /** The tail with parameters is cut from ANY message (another driver, a format change). */
  paramsTail: /\n\s*params:[\s\S]*$/,
} as const;

deepFreeze(SAGA_ERROR_TEXT);
