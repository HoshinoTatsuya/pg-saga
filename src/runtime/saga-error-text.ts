import { SAGA_DEFAULTS } from '../constants/saga-defaults.constant';
import { sagaErrorPart } from './saga-error-part';
import { SAGA_ERROR_TEXT } from './saga-error-text-patterns.constant';

/**
 * The failure text for the journal and `last_error`: the message and code (SQLSTATE) along the
 * `cause` chain: the driver wrapper with SQL and parameters is skipped, the cause stays.
 * Without NUL and without lone surrogates (U+FFFD instead of them), truncated at the ceiling,
 * a surrogate pair is not split. It does not throw on any value.
 */
export const sagaErrorText = (error: unknown, max: number = SAGA_DEFAULTS.errorMaxLength): string => {
  const parts: string[] = [];
  let current: unknown = error;
  for (
    let depth = 0;
    depth < SAGA_ERROR_TEXT.causeDepth && current !== undefined && current !== null;
    depth += 1
  ) {
    const part = sagaErrorPart(current);
    if (part !== null && part.length > 0) {
      parts.push(part);
    }
    try {
      current = (current as { cause?: unknown }).cause;
    } catch {
      // Reading the cause threw (Proxy): the chain ends here.
      current = undefined;
    }
  }
  // Empty means either there was only the query wrapper (its text is hidden: it carries parameters),
  // or a failure without a description (`abort()` without a reason, `undefined`): do not confuse them.
  let wrapperOnly: unknown;
  try {
    wrapperOnly = (error as { message?: unknown } | null)?.message;
  } catch {
    wrapperOnly = undefined;
  }
  const raw =
    parts.length > 0
      ? parts.join(' ← ')
      : typeof wrapperOnly === 'string' && SAGA_ERROR_TEXT.queryWrapper.test(wrapperOnly)
        ? 'query failure (the driver text is hidden: it carries parameters)'
        : 'failure without a description';
  // NUL and a lone half of a surrogate pair: jsonb accepts neither
  // (22P05/22P02 in the middle of a transition transaction or a participant reply).
  const clean = raw.replaceAll('\u0000', '').toWellFormed();
  if (clean.length <= max) {
    return clean;
  }
  let cut = max - 1;
  const last = clean.charCodeAt(cut - 1);
  if (last >= 0xd800 && last <= 0xdbff) {
    cut -= 1;
  }
  return `${clean.slice(0, cut)}…`;
};
