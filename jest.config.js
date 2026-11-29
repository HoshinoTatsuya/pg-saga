/**
 * The full suite runs ONLY through `pnpm test` (jest-groups: groups of
 * ≤300 tests, ≤2 workers, sequentially). Plain `jest` is for one or two
 * files, and also with --maxWorkers=2.
 */

/** @type {import('jest').Config} */
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  testMatch: ['**/*.spec.ts'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  maxWorkers: 2,
  // An explicit ceiling for every test and hook: specs that wait (locks, a connection
  // break, a replica race) fail as a test when they hang instead of holding the shared
  // run queue.
  testTimeout: 15_000,
  clearMocks: true,
  restoreMocks: true,
};
