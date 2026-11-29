import { deepFreeze } from './deep-freeze';
import * as entry0 from './index';

/**
 * Every exported object value is frozen deeply: otherwise any
 * dependency of a consumer could rewrite the package dictionary for the whole process.
 * Set and Map are always a violation (`Object.freeze` does not prevent `add`).
 */
const ENTRIES: ReadonlyArray<readonly [string, Record<string, unknown>]> = [
  ['.', entry0 as Record<string, unknown>],
];

const unfrozen = (value: unknown, path: string, seen: Set<unknown>): string[] => {
  if (typeof value !== 'object' || value === null || seen.has(value)) {
    return [];
  }
  seen.add(value);
  const own = Object.isFrozen(value) && !(value instanceof Set) && !(value instanceof Map) ? [] : [path];
  return own.concat(...Object.entries(value).map(([key, inner]) => unfrozen(inner, `${path}.${key}`, seen)));
};

describe('exported values are frozen', () => {
  it.each(ENTRIES)('entry %s: dictionaries and arrays, deeply', (_entry, api) => {
    const values = Object.entries(api).filter(([, value]) => typeof value === 'object' && value !== null);
    expect(values.flatMap(([name, value]) => unfrozen(value, name, new Set()))).toEqual([]);
  });

  it('the sample did not degenerate: the package dictionaries are in place', () => {
    const objects = ENTRIES.flatMap(([, api]) =>
      Object.values(api).filter((value) => typeof value === 'object' && value !== null),
    );
    expect(objects.length).toBeGreaterThanOrEqual(8);
  });

  it('deepFreeze: nested objects and arrays; a regex with g, Set and Map are refused', () => {
    const value = { list: ['a', { deep: [1] }], nested: { flag: true } };
    deepFreeze(value);
    expect([value, value.list, value.list[1], value.nested].every((item) => Object.isFrozen(item))).toBe(
      true,
    );
    expect(() => deepFreeze({ pattern: /x/g })).toThrow('flag g');
    expect(() => deepFreeze({ names: new Set(['a']) })).toThrow('Set');
    expect(() => deepFreeze({ byName: new Map() })).toThrow('Map');
    expect(() => deepFreeze({ pattern: /x/i })).not.toThrow();
  });
});
