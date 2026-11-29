/**
 * A value → a string for a failure text, also when `String()` throws:
 * an object without a prototype (`Object.create(null)`), a broken `toString`, a Proxy with
 * throwing traps. Otherwise a refusal with a reason would turn into a TypeError
 * "Cannot convert object to primitive value", and where the text is written to the
 * step failure journal, the failure would not be recorded at all: the delivery would be retried
 * until DEAD, and the instance would stay running.
 */
export const sagaValueText = (value: unknown): string => {
  try {
    return String(value);
  } catch {
    try {
      return Object.prototype.toString.call(value);
    } catch {
      return '[the value cannot be converted to text]';
    }
  }
};
