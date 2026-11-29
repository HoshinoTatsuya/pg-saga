import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

/**
 * The exports map is the API boundary: a dist file outside it is unavailable to a consumer.
 * The root entry leads to an existing source module, separately for import
 * (`.d.mts`) and require (`.d.ts`), and matches main/types for those who read
 * only them. There are no subpaths, so there are no typesVersions; bin is an existing module.
 */
const ROOT = join(__dirname, '..');
const manifest = JSON.parse(readFileSync(join(ROOT, 'package.json'), 'utf8')) as {
  main: string;
  types: string;
  exports: Record<string, unknown>;
  typesVersions?: unknown;
  bin: Record<string, string>;
};

interface Conditions {
  types: string;
  default: string;
}

describe('the package exports map', () => {
  it('the entries are exactly the root and package.json', () => {
    expect(Object.keys(manifest.exports).sort()).toEqual(['.', './package.json']);
    expect(manifest.typesVersions).toBeUndefined();
  });

  it('root: import and require lead to an existing module; require matches main/types', () => {
    const root = manifest.exports['.'] as { import: Conditions; require: Conditions };
    for (const conditions of [root.import, root.require]) {
      expect(conditions.types.replace(/\.d\.m?ts$/, '')).toBe(conditions.default.replace(/\.js$/, ''));
      expect(
        existsSync(join(ROOT, conditions.default.replace(/^\.\/dist\//, 'src/').replace(/\.js$/, '.ts'))),
      ).toBe(true);
    }
    expect(root.import.types.endsWith('.d.mts')).toBe(true);
    expect(root.require).toEqual({ types: manifest.types, default: manifest.main });
  });

  it('bin leads to an existing source module', () => {
    const targets = Object.values(manifest.bin);
    expect(targets).toHaveLength(1);
    for (const target of targets) {
      expect(existsSync(join(ROOT, target.replace(/^\.\/dist\//, 'src/').replace(/\.js$/, '.ts')))).toBe(
        true,
      );
    }
  });
});
