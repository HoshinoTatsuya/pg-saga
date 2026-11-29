import { deepFreeze } from '../deep-freeze';

/**
 * `Object.prototype.toString` tags of values that `JSON.stringify` silently
 * empties: `{}` instead of the contents (Map, Set, WeakMap, WeakSet, Promise) or
 * without the message and stack (Error and its subclasses: the fields are non-enumerable), `{}` for
 * RegExp, ArrayBuffer and WeakRef. Typed arrays and DataView are caught by
 * `ArrayBuffer.isView` (each has its own tag; JSON spreads them into the keys
 * "0", "1"…). A tag, and
 * not `instanceof`: a value from another realm (vm, worker) is recognized too.
 */
export const SAGA_LOSSY_TAGS: readonly string[] = [
  '[object Map]',
  '[object Set]',
  '[object WeakMap]',
  '[object WeakSet]',
  '[object Promise]',
  '[object Error]',
  // RegExp, buffers and a weak reference also become `{}`.
  '[object RegExp]',
  '[object ArrayBuffer]',
  '[object SharedArrayBuffer]',
  '[object WeakRef]',
];

deepFreeze(SAGA_LOSSY_TAGS);
