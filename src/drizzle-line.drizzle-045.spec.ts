import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { npmVersion } from 'drizzle-orm/version';

import { DRIZZLE_LINE } from './testing/drizzle-line';

/**
 * The main run loads the root drizzle-orm 0.45 (the devDependency), and the 1.0 run leaves this
 * file out (`*.drizzle-045.*`): if it did not, this check would fail there. The 1.0 counterpart
 * is test-deps/drizzle-1/specs/drizzle-line.drizzle-1.db.spec.ts.
 */
it('drizzle-orm of this run is the root devDependency', () => {
  const declared = JSON.parse(readFileSync(join(__dirname, '..', 'package.json'), 'utf8')) as {
    devDependencies: Record<string, string>;
  };
  expect(npmVersion).toBe(declared.devDependencies['drizzle-orm']);
  expect(DRIZZLE_LINE).toBe('0.45');
});
