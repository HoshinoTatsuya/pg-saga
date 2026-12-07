#!/usr/bin/env bash
# Consumer matrix: the built package (npm pack) is installed into throwaway
# projects with different module settings, and in each one the tables from
# `defineSagaTables` are passed to the consumer's OWN drizzle functions
# (`getTableName`, `db.insert`). tsc, ts-jest and loading the entry at
# runtime are checked: the package declarations for import (`.d.mts`) and require (`.d.ts`)
# resolve drizzle differently, and the divergence is visible only in the consumer.
#
# A separate case is installing with npm (unlike pnpm, it refuses on a
# peer mismatch) together with neighbouring packages of the family: the pg-runtime peer
# `^0.6.0` did not install next to project-scope 0.2.1 (`^0.7.1`) without
# `--legacy-peer-deps` — ERESOLVE.
#
# The `*-drizzle1` cases install drizzle-orm 1.0 (an RC, ES modules only) instead of 0.45: the consumer's own
# drizzle 1.0 types and its `drizzle({ client })` handle (the only form 1.0 reads) must be accepted by the
# package, a CommonJS project loads drizzle through Node 24 `require(esm)`, and the consumer's ts-jest needs
# drizzle's files transpiled to CommonJS (jest's CommonJS runtime cannot load ES modules).
#
# Run: scripts/consumer-matrix.sh. Directories come from mkdtemp and are removed at the end.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/pg-saga-consumers-XXXXXX")"
cleanup() {
  case "${WORK}" in
    "${TMPDIR:-/tmp}"/pg-saga-consumers-*) rm -rf "${WORK}" ;;
  esac
}
trap cleanup EXIT

(cd "${ROOT}" && pnpm build >/dev/null && npm pack --silent --pack-destination "${WORK}" >/dev/null)
TARBALL="$(ls "${WORK}"/hoshinotatsuya-pg-saga-*.tgz)"

CONSUMER_TS="import { getTableName } from 'drizzle-orm';
import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import type { Pool } from 'pg';
import { OutboxInbox, OutboxStore } from '@hoshinotatsuya/outbox';
import { defineSaga, defineSagaTables, SagaAdmin, SagaOrchestrator, sagaTransactionRunner, SAGA_STATUS } from '@hoshinotatsuya/pg-saga';

// skipLibCheck hides errors in the package declarations, and an unresolvable import in them
// silently becomes any: then the table is "accepted" by anything. The assertion
// below does not compile if even one export became any.
type IsAny<T> = 0 extends 1 & T ? true : false;
type NotAny<T> = IsAny<T> extends true ? never : true;
export const typed: [
  NotAny<typeof SagaOrchestrator>, NotAny<typeof SagaAdmin>, NotAny<typeof defineSaga>,
  NotAny<typeof sagaTransactionRunner>, NotAny<ReturnType<typeof defineSagaTables>['instances']>,
] = [true, true, true, true, true];

export const tables = defineSagaTables({ instances: 'app_sagas', journal: 'app_saga_steps' });
export const tableName: string = getTableName(tables.instances);
export const insertRaw = (db: NodePgDatabase) =>
  db.insert(tables.instances).values({
    id: 's', name: 'n', version: 1, steps: ['a'], status: SAGA_STATUS.running, stepIndex: 0, attempt: 1,
    context: {}, createdAt: new Date(), updatedAt: new Date(),
  });
export const saga = defineSaga<{ orderId: string }>('order', { version: 1 })
  .step('reserve', { execute: async ({ context }) => ({ reservationId: context.orderId }) })
  .step('ship', { execute: async ({ context }) => ({ shipped: context.reservationId }) })
  .build();
// The input is an interface; the compensation of a step that changes a field type sees the context after the step.
interface OrderInput {
  orderId: string;
  status: 'new';
}
export const retyped = defineSaga<OrderInput>('retyped', { version: 1 })
  .step('pay', {
    execute: async () => ({ status: 'paid' as const }),
    compensate: async ({ context }) => {
      const status: 'paid' = context.status;
      const orderId: string = context.orderId;
      void status;
      void orderId;
    },
  })
  .build();
export const orchestrator = (db: NodePgDatabase) =>
  new SagaOrchestrator({
    db,
    outbox: new OutboxStore(db, { table: 'app_outbox' }),
    inbox: new OutboxInbox(db, { table: 'app_inbox' }),
    tables: { instances: 'app_sagas', journal: 'app_saga_steps' },
  }).register(saga);
// The consumer's own database handle (drizzle 1.0 reads only the config form: drizzle({ client })).
export const orchestratorOf = (pool: Pool) => orchestrator(drizzle({ client: pool }));
export const startInTransaction = (db: NodePgDatabase) =>
  db.transaction((tx) => orchestrator(db).start(tx, saga, { id: 'o-1', input: { orderId: '1' } }));
"

SPEC_TS="import { tableName } from './consumer';

it('the library table is accepted by the consumer drizzle functions', () => {
  expect(tableName).toBe('app_sagas');
});
"

failures=0
run_case() {
  local label="$1" module="$2" resolution="$3" type="$4" jest="$5" drizzle="${6:-0.45.2}" pg_runtime="0.12.0"
  local dir="${WORK}/${label}"
  mkdir -p "${dir}/src"
  cat >"${dir}/package.json" <<JSON
{
  "name": "consumer-${label}",
  "private": true,
  "type": "${type}",
  "dependencies": {
    "@hoshinotatsuya/pg-saga": "file:${TARBALL}",
    "@hoshinotatsuya/outbox": "0.9.0",
    "@hoshinotatsuya/pg-runtime": "${pg_runtime}",
    "drizzle-orm": "${drizzle}",
    "pg": "8.21.0"
  },
  "devDependencies": {
    "@types/jest": "30.0.0",
    "@types/node": "24.0.15",
    "@types/pg": "8.23.1",
    "jest": "30.4.2",
    "ts-jest": "29.4.11",
    "typescript": "6.0.3"
  }
}
JSON
  local resolution_line=""
  if [[ -n "${resolution}" ]]; then
    resolution_line="\"moduleResolution\": \"${resolution}\","
  fi
  cat >"${dir}/tsconfig.json" <<JSON
{
  "compilerOptions": {
    "module": "${module}",
    ${resolution_line}
    "target": "ES2024",
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "types": ["jest", "node"],
    "noEmit": true
  },
  "include": ["src"]
}
JSON
  printf '%s' "${CONSUMER_TS}" >"${dir}/src/consumer.ts"
  # ESM with nodenext requires an extension in a relative import; the CJS jest runner does not.
  if [[ "${type}" == "module" && "${resolution}" == "nodenext" ]]; then
    printf '%s' "${SPEC_TS}" | sed "s#'./consumer'#'./consumer.js'#" >"${dir}/src/consumer.spec.ts"
  else
    printf '%s' "${SPEC_TS}" >"${dir}/src/consumer.spec.ts"
  fi
  if [[ "${drizzle}" == 1.* ]]; then
    cat >"${dir}/jest.config.js" <<'JS'
// drizzle-orm 1.x ships only ES modules: its files (by their real path in the pnpm store) are
// transpiled to CommonJS without a type check; the rest of node_modules is not transformed.
const DRIZZLE_1_FILES = '/drizzle-orm@1\\.[^/]*/node_modules/drizzle-orm/';
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  transform: {
    '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }],
    [`${DRIZZLE_1_FILES}.+\\.js$`]: [
      'ts-jest',
      { tsconfig: { allowJs: true, isolatedModules: true, module: 'commonjs', target: 'es2023', esModuleInterop: true } },
    ],
  },
  transformIgnorePatterns: [`^(?!.*${DRIZZLE_1_FILES}).*/node_modules/`],
  maxWorkers: 2,
};
JS
  else
    cat >"${dir}/jest.config.js" <<'JS'
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  maxWorkers: 2,
};
JS
  fi
  (cd "${dir}" && pnpm install --prefer-offline --silent >"${dir}/install.log" 2>&1) || {
    echo "${label}: install failed"; tail -5 "${dir}/install.log"; failures=$((failures + 1)); return
  }
  # The case checks the drizzle line and the pg-runtime version it names: a case that silently got another
  # version proves nothing.
  local installed
  installed="$(cd "${dir}" && node -p 'require("./node_modules/drizzle-orm/package.json").version')"
  if [[ "${installed}" != "${drizzle}" ]]; then
    echo "${label}: drizzle-orm ${installed} is installed, ${drizzle} expected"; failures=$((failures + 1)); return
  fi
  installed="$(cd "${dir}" && node -p 'require("./node_modules/@hoshinotatsuya/pg-runtime/package.json").version')"
  if [[ "${installed}" != "${pg_runtime}" ]]; then
    echo "${label}: pg-runtime ${installed} is installed, ${pg_runtime} expected"; failures=$((failures + 1)); return
  fi
  if (cd "${dir}" && node_modules/.bin/tsc -p tsconfig.json >"${dir}/tsc.log" 2>&1); then
    echo "${label}: tsc is green"
  else
    echo "${label}: tsc is RED"; head -5 "${dir}/tsc.log"; failures=$((failures + 1))
  fi
  # The runtime of the same condition the declarations pick: import for an ESM project, require for CJS.
  local runtime='const s = require("@hoshinotatsuya/pg-saga"); if (typeof s.SagaOrchestrator !== "function" || !Object.isFrozen(s.SAGA_STATUS)) process.exit(1);'
  if [[ "${type}" == "module" ]]; then
    runtime='const s = await import("@hoshinotatsuya/pg-saga"); if (typeof s.SagaOrchestrator !== "function" || !Object.isFrozen(s.SAGA_STATUS)) process.exit(1);'
  fi
  if (cd "${dir}" && node --input-type="$([[ "${type}" == "module" ]] && echo module || echo commonjs)" -e "${runtime}" >"${dir}/runtime.log" 2>&1); then
    echo "${label}: entry runtime is green"
  else
    echo "${label}: entry runtime is RED"; head -5 "${dir}/runtime.log"; failures=$((failures + 1))
  fi
  if [[ "${jest}" == "jest" ]]; then
    if (cd "${dir}" && node_modules/.bin/jest --maxWorkers=2 >"${dir}/jest.log" 2>&1); then
      echo "${label}: ts-jest is green ($(grep -E '^Tests:' "${dir}/jest.log"))"
    else
      echo "${label}: ts-jest is RED"; grep -E 'TS[0-9]+|Tests:' "${dir}/jest.log" | head -5; failures=$((failures + 1))
    fi
  fi
}

run_case commonjs commonjs "" commonjs jest
run_case node16 node16 node16 commonjs jest
run_case nodenext nodenext nodenext commonjs jest
run_case bundler-esm esnext bundler module tsc-only
run_case nodenext-esm nodenext nodenext module tsc-only
# drizzle-orm 1.0 (RC).
run_case commonjs-drizzle1 commonjs "" commonjs jest 1.0.0-rc.6
run_case nodenext-drizzle1 nodenext nodenext commonjs jest 1.0.0-rc.6
run_case nodenext-esm-drizzle1 nodenext nodenext module tsc-only 1.0.0-rc.6

# npm without peer-relaxing flags: the package installs next to project-scope 0.2.1 and
# pg-runtime 0.7.1 on the latest drizzle-orm/pg, and the entry loads at runtime,
# with all the supported outbox lines (peer `^0.6.0 || ^0.7.0 || ^0.8.0 || ^0.9.0`).
npm_family_case() {
  local outbox="$1" runtime="$2" neighbour="$3"
  local label="npm-family-outbox-${outbox}-runtime-${runtime}"
  local dir="${WORK}/${label}"
  mkdir -p "${dir}"
  cat >"${dir}/package.json" <<JSON
{
  "name": "consumer-${label}",
  "private": true,
  "dependencies": {
    "@hoshinotatsuya/pg-saga": "file:${TARBALL}",
    ${neighbour}
    "@hoshinotatsuya/pg-runtime": "${runtime}",
    "@hoshinotatsuya/outbox": "${outbox}",
    "drizzle-orm": "0.45.4",
    "pg": "8.23.1"
  }
}
JSON
  if (cd "${dir}" && npm install --legacy-peer-deps=false --strict-peer-deps=false --no-audit --no-fund >"${dir}/install.log" 2>&1); then
    echo "${label}: npm install without flags is green"
  else
    echo "${label}: npm install without flags is RED"; grep -E 'ERESOLVE|peer|Could not resolve' "${dir}/install.log" | head -8
    failures=$((failures + 1)); return
  fi
  if (cd "${dir}" && node -e 'const s = require("@hoshinotatsuya/pg-saga"); const r = require("@hoshinotatsuya/pg-runtime/package.json"); if (typeof s.SagaOrchestrator !== "function" || r.version !== process.argv[1]) process.exit(1);' "${runtime}" >"${dir}/runtime.log" 2>&1); then
    echo "${label}: runtime with pg-runtime ${runtime} is green"
  else
    echo "${label}: runtime with pg-runtime ${runtime} is RED"; head -5 "${dir}/runtime.log"; failures=$((failures + 1))
  fi
}
# Only the latest lines are publicly released (outbox 0.8 and 0.9, pg-runtime 0.9, 0.10 and 0.11, project-scope 0.3):
# the earlier ones (outbox 0.6/0.7, pg-runtime 0.7/0.8) were not published on npmjs.com, their compatibility
# was checked before publishing and is not repeated in the public CI: there is nothing to install.
npm_family_case 0.8.1 0.9.1 '"@hoshinotatsuya/project-scope": "0.3.2",'
npm_family_case 0.8.1 0.9.1 ''
npm_family_case 0.9.0 0.10.0 ''
npm_family_case 0.9.0 0.11.0 ''

if [[ "${failures}" -gt 0 ]]; then
  echo "consumer matrix: ${failures} red"
  exit 1
fi
echo "consumer matrix: all green"
