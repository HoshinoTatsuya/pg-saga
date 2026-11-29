/**
 * The same suite against drizzle-orm 1.0 (test-deps/drizzle-1, its own workspace package, so
 * drizzle's peers resolve to that package's copies and the root keeps 0.45). Part of `pnpm test`
 * (scripts/test-drizzle-lines.sh), through jest-groups like the main run.
 *
 * Specs for 0.45 only (`*.drizzle-045.*`) are left out; specs for 1.0 only live in
 * test-deps/drizzle-1/specs (outside `src`: they do not compile against the root drizzle-orm 0.45,
 * and `pnpm typecheck` checks them with tsconfig.drizzle-1.json). The mapping covers every
 * `drizzle-orm` request of the run, including the ones from @hoshinotatsuya/pg-runtime and @hoshinotatsuya/outbox.
 *
 * drizzle-orm 1.0 ships only ES modules. Node 24 loads them from the package's CommonJS build
 * (`require` of an ES module); jest's CommonJS runtime does not, so drizzle's files are transpiled
 * to CommonJS by ts-jest (TypeScript `allowJs`, `isolatedModules`: no type check); the rest of
 * node_modules is not transformed.
 */
const base = require('./jest.config.js');

const DRIZZLE_1 = '<rootDir>/test-deps/drizzle-1/node_modules/drizzle-orm';
/** drizzle-orm 1.x files by their real path in the pnpm store (jest resolves symlinks). */
const DRIZZLE_1_FILES = '/drizzle-orm@1\\.[^/]*/node_modules/drizzle-orm/';

/** @type {import('jest').Config} */
module.exports = {
  ...base,
  roots: [...base.roots, '<rootDir>/test-deps/drizzle-1/specs'],
  testPathIgnorePatterns: ['/node_modules/', '\\.drizzle-045\\.'],
  moduleNameMapper: {
    ...base.moduleNameMapper,
    '^drizzle-orm$': `${DRIZZLE_1}/index.js`,
    '^drizzle-orm/(.*)$': `${DRIZZLE_1}/$1`,
  },
  transform: {
    ...base.transform,
    [`${DRIZZLE_1_FILES}.+\\.js$`]: [
      'ts-jest',
      {
        tsconfig: {
          allowJs: true,
          isolatedModules: true,
          module: 'commonjs',
          target: 'es2023',
          esModuleInterop: true,
        },
      },
    ],
  },
  transformIgnorePatterns: [`^(?!.*${DRIZZLE_1_FILES}).*/node_modules/`],
};
