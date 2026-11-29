import { npmVersion } from 'drizzle-orm/version';

/**
 * The drizzle-orm line this test run loaded: `0.45` (the root devDependency) or `1`
 * (test-deps/drizzle-1, jest.drizzle-1.config.js). Any other version is an error, not a guess:
 * specs that expect line-specific drizzle behaviour would otherwise compare against the wrong line.
 */
export const DRIZZLE_LINE: '0.45' | '1' = ((version: string) => {
  if (version.startsWith('0.45.')) {
    return '0.45';
  }
  if (version.startsWith('1.')) {
    return '1';
  }
  throw new Error(`drizzle-orm ${version}: the specs know the lines 0.45 and 1`);
})(npmVersion);
