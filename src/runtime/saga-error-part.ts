import { SAGA_ERROR_TEXT } from './saga-error-text-patterns.constant';
import { sagaValueText } from './saga-value-text';

/**
 * One error of the `cause` chain → a string for the failure text: `[SQLSTATE] Name: message`
 * without the `params` tail; a driver query wrapper gives `null` (its text carries the parameters).
 * An error is recognized by shape (a `message` string), not by `instanceof`: for an error from
 * another realm (vm, a second copy of the package) the name would otherwise be lost. A value
 * whose reading throws (Proxy) gives a text, not a failure.
 */
export const sagaErrorPart = (error: unknown): string | null => {
  try {
    const message = (error as { message?: unknown } | null)?.message;
    if (typeof message === 'string') {
      const text = message.replace(SAGA_ERROR_TEXT.paramsTail, '');
      if (SAGA_ERROR_TEXT.queryWrapper.test(text)) {
        return null;
      }
      const name = (error as { name?: unknown }).name;
      const code = (error as { code?: unknown }).code;
      const prefix = typeof code === 'string' && code.length > 0 ? `[${code}] ` : '';
      return `${prefix}${typeof name === 'string' && name.length > 0 ? `${name}: ` : ''}${text}`;
    }
  } catch {
    // Reading the fields threw: what remains is the text of the value itself.
  }
  return error === undefined ? null : sagaValueText(error);
};
