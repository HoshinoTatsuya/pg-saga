#!/usr/bin/env bash
# The published declarations against both drizzle-orm lines: emits the .d.ts of the build (built with the root
# drizzle-orm 0.45) and compiles scripts/public-types/consumer.ts against them, once with drizzle-orm 0.45 and once
# with 1.0 (test-deps/drizzle-1), with skipLibCheck: false. A declaration that names a type of only one line (or an
# @hoshinotatsuya/outbox or @hoshinotatsuya/pg-runtime type that does) fails here instead of silently turning into any under skipLibCheck.
#
# drizzle-orm's own declarations do not compile without skipLibCheck (missing optional drivers such as `gel` and
# `mysql2`, errors in its mysql/singlestore builders), so errors located in drizzle-orm's files are dropped; every
# other error, and every line of the compiler output that is not an error of a known file, fails the check.
#
# Output goes to node_modules/.cache/pg-saga-public-types (inside the repository, so `pg`, `@types/pg` and
# @hoshinotatsuya/outbox and @hoshinotatsuya/pg-runtime resolve as for a consumer); the directory is recreated on every run.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${ROOT}/node_modules/.cache/pg-saga-public-types"
TSC="${ROOT}/node_modules/.bin/tsc"
case "${OUT}" in
  "${ROOT}"/node_modules/.cache/pg-saga-public-types) rm -rf "${OUT}" ;;
  *) echo "unexpected output directory ${OUT}" >&2; exit 1 ;;
esac
mkdir -p "${OUT}"
"${TSC}" -p "${ROOT}/tsconfig.build.json" --emitDeclarationOnly --declarationMap false --outDir "${OUT}/dist"
# The emit must not degenerate: without the entry declarations the consumer would fail for the wrong reason.
for entry in index; do
  [[ -f "${OUT}/dist/${entry}.d.ts" ]] || { echo "no ${entry}.d.ts emitted" >&2; exit 1; }
done
check_line() {
  local line="$1" drizzle="$2"
  [[ -f "${drizzle}/package.json" ]] || { echo "drizzle-orm ${line} is not installed at ${drizzle}" >&2; exit 1; }
  cat >"${OUT}/tsconfig.${line}.json" <<JSON
{
  "compilerOptions": {
    "target": "es2023",
    "lib": ["es2023"],
    "module": "nodenext",
    "moduleResolution": "nodenext",
    "strict": true,
    "exactOptionalPropertyTypes": true,
    "noUncheckedIndexedAccess": true,
    "skipLibCheck": false,
    "noEmit": true,
    "types": ["node"],
    "paths": {
      "@hoshinotatsuya/pg-saga": ["${OUT}/dist/index.d.ts"],
      "drizzle-orm": ["${drizzle}/index.d.ts"],
      "drizzle-orm/*": ["${drizzle}/*"]
    }
  },
  "files": ["${ROOT}/scripts/public-types/consumer.ts"]
}
JSON
  local log="${OUT}/tsc.${line}.log" code=0
  "${TSC}" -p "${OUT}/tsconfig.${line}.json" --pretty false >"${log}" 2>&1 || code=$?
  node "${ROOT}/scripts/public-types/judge-tsc-output.cjs" "${log}" "${code}"
  echo "public types: drizzle-orm ${line} ($(node -p "require('${drizzle}/package.json').version"))"
}
check_line 0.45 "${ROOT}/node_modules/drizzle-orm"
check_line 1 "${ROOT}/test-deps/drizzle-1/node_modules/drizzle-orm"
