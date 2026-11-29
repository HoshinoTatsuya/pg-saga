import { SAGA_LOSSY_TAGS } from '../constants/saga-lossy-tags.constant';
import { SagaPayloadError } from '../errors/saga-payload.error';
import type { SagaContext } from '../types/saga-context.type';
import { sagaJsonHasLoneSurrogate } from './saga-json-has-lone-surrogate';
import { sagaJsonHasNul } from './saga-json-has-nul';
import { sagaValueText } from './saga-value-text';

/**
 * A step output → an object for the context: nothing (`undefined`/`null`) gives an empty
 * object; an object goes through JSON (what the next step sees after reading from the
 * database is exactly what this transition sees). What is not an object AFTER JSON
 * (an array, a primitive, and an object with `toJSON()` returning a non-object: a `Date`
 * becomes a string, and that would spread into the keys "0"…"23" in the context),
 * and a BigInt, NUL and a lone surrogate in a string (jsonb does not store them), and Map, Set, Error anywhere
 * inside (JSON silently turns them into `{}`) is a step failure without retries.
 */
export const sagaOutput = (what: string, output: unknown): SagaContext => {
  if (output === undefined || output === null) {
    return {};
  }
  if (typeof output !== 'object' || Array.isArray(output)) {
    throw new SagaPayloadError(`${what}: the step output must be an object or nothing, got ${typeof output}`);
  }
  let text: string | undefined;
  try {
    text = JSON.stringify(output, (key, value: unknown) => {
      // Containers and objects whose contents JSON loses SILENTLY: Map and Set
      // become `{}`, Error loses its message and stack (the fields are
      // non-enumerable). The next step would get an empty object without a failure.
      const tag = typeof value === 'object' && value !== null ? Object.prototype.toString.call(value) : '';
      if (SAGA_LOSSY_TAGS.includes(tag) || ArrayBuffer.isView(value)) {
        throw new SagaPayloadError(
          `${what}: ${key === '' ? 'the step output' : `field ${key}`} has type ${tag.slice(8, -1)}, JSON loses its contents; convert it to an object or an array`,
        );
      }
      return value;
    });
  } catch (error) {
    if (error instanceof SagaPayloadError) {
      throw error;
    }
    throw new SagaPayloadError(
      `${what}: the step output does not serialize to JSON (${sagaValueText(error)})`,
    );
  }
  if (text === undefined) {
    // `toJSON()` that returned undefined: otherwise a TypeError below instead of a step failure.
    throw new SagaPayloadError(
      `${what}: the step output cannot be represented in JSON (toJSON returned undefined)`,
    );
  }
  if (sagaJsonHasNul(text)) {
    throw new SagaPayloadError(`${what}: NUL in an output string; jsonb does not store it`);
  }
  if (sagaJsonHasLoneSurrogate(text)) {
    throw new SagaPayloadError(
      `${what}: a lone half of a surrogate pair in an output string (truncated in the middle of an emoji?); jsonb does not store it`,
    );
  }
  const parsed: unknown = JSON.parse(text);
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new SagaPayloadError(
      `${what}: the step output in JSON is not an object (${Array.isArray(parsed) ? 'an array' : typeof parsed}; toJSON?)`,
    );
  }
  return parsed as SagaContext;
};
